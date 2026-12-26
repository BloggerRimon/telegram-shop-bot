import ast
import asyncio
import copy
import datetime
import pathlib
import unittest
from types import SimpleNamespace
from unittest.mock import patch, AsyncMock
import dantehub_api as d

P = {"id": "seller_4", "type": d.PROVIDER_TYPE, "enabled": True,
     "base_url": d.BASE_URL, "api_key": "dummy-for-test-only"}
PID = "12345678-1234-1234-1234-123456789012"
TESTID = "87654321-1234-1234-1234-123456789012"
ROW = {"id": PID, "title": "Example product", "price": 1.5, "currency": "USDT",
       "description": "test", "in_stock": True, "stock": 5, "stock_is_stale": False}
TESTROW = {**ROW, "id": TESTID, "title": "Test API for Developers", "price": 0.01}


def oresponse(order, status="processing", **kw):
    return {"order_id": "provider-order-42", "product_id": order["api_product_id"],
            "ref": order["dante_ref"], "qty": order["qty"], "currency": "USDT",
            "unit_price": float(order["dante_unit_cost"]),
            "total": float(order["dante_unit_cost"])*order["qty"], "status": status,
            "delivery": "ONLY CUSTOMER DELIVERY" if status=="delivered" else None, **kw}


class Adapter(unittest.TestCase):
    def setUp(self):
        d._CACHE.clear()
        d._CALLS.clear()

    def test_auth_exact_origin_header_safe_no_redirect(self):
        class Resp:
            status_code = 200
            def json(self): return {"ok": True, "balance": 2, "currency": "USDT"}
        def transport(method,url,**kw):
            self.assertEqual(url, d.BASE_URL+"/balance")
            self.assertEqual(kw["headers"]["Authorization"], "Bearer dummy-for-test-only")
            self.assertFalse(kw["allow_redirects"])
            self.assertNotIn("dummy-for-test-only", url)
            return Resp()
        self.assertTrue(d.request(P,"GET","/balance",transport=transport)["ok"])
        with self.assertRaises(d.DanteError):
            d.request({**P,"base_url":"https://attacker.example"},"GET","/balance",transport=transport)

    def test_catalogue_cache_filters_test_and_currency(self):
        data={"products":[ROW,TESTROW,{**ROW,"id":"12345678-1234-1234-1234-123456789013","currency":"EUR"}]}
        with patch.object(d,"request",return_value=data) as request:
            products,total=d.products(P)
            self.assertEqual(total,1)
            self.assertEqual(products[0]["id"],PID)
            d.products(P)
            self.assertEqual(request.call_count,1)

    def test_unknown_stale_stock_not_zero(self):
        for row in ({**ROW,"stock":None},{**ROW,"stock_is_stale":True}):
            p=d._product(row)
            self.assertIsNone(p["stock"])
            self.assertFalse(d.mapping_snapshot(p)["api_stock_known"])
        self.assertEqual(d._product({**ROW,"in_stock":False})["stock"],0)

    def test_malformed_catalogue_fails_closed(self):
        with patch.object(d,"request",return_value={"products":[ROW,{"id":"broken"}]}):
            with self.assertRaises(d.DanteError):
                d.products(P)

    def test_preflight_block_price_increase_balance_and_test(self):
        with patch.object(d,"catalogue",return_value=[d._product(ROW),d._product(TESTROW)]),patch.object(d,"balance",return_value={"currency":"USDT","balance":10}):
            mapping={"api_product_id":PID,"api_cost":1.5}
            self.assertEqual(d.preflight(P,mapping,2,4)["unit_cost"],"1.5")
            for m,qty,total in [(mapping,21,100),(mapping,2,2),({**mapping,"api_cost":1},1,3),({**mapping,"api_product_id":TESTID},1,3)]:
                with self.assertRaises(d.DanteError): d.preflight(P,m,qty,total)
        with patch.object(d,"catalogue",return_value=[d._product(ROW)]),patch.object(d,"balance",return_value={"currency":"USDT","balance":0}):
            with self.assertRaises(d.DanteError): d.preflight(P,mapping,1,4)

    def test_rate_limit(self):
        class Resp:
            status_code=200
            def json(self):return {"ok":True}
        for _ in range(45): d.request(P,"GET","/balance",transport=lambda *a,**k: Resp())
        with self.assertRaisesRegex(d.DanteError,"rate limited"):
            d.request(P,"GET","/balance",transport=lambda *a,**k: Resp())

    def test_synthetic_test_fixed_ref_not_repeated(self):
        calls=[]
        def submit(provider,order):
            calls.append(copy.deepcopy(order))
            return oresponse(order,"delivered")
        def lookup(provider,ref):
            if not calls:raise d.DanteError("not_found")
            return oresponse(calls[0],"delivered")
        with patch.object(d,"_lookup",side_effect=lookup),patch.object(d,"_submit",side_effect=submit),patch.object(d,"catalogue",return_value=[d._product(TESTROW)]),patch.object(d,"balance",return_value={"currency":"USDT","balance":.01}):
            self.assertEqual(d.test_order(P),("delivered",True))
            self.assertEqual(d.test_order(P),("delivered",True))
        self.assertEqual(len(calls),1)
        self.assertEqual(calls[0]["dante_ref"],d.TEST_REF)
        self.assertEqual(calls[0]["qty"],1)
        self.assertEqual(calls[0]["dante_unit_cost"],"0.01")
        with patch.object(d,"_lookup",side_effect=d.DanteError("not_found")),patch.object(d,"catalogue",return_value=[d._product({**TESTROW,"price":.02})]),patch.object(d,"_submit") as submit:
            with self.assertRaises(d.DanteError):d.test_order(P)
            submit.assert_not_called()


class DurableFlow(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.order = {"id": 100, "user_id": 200, "provider_id": d.PROVIDER_ID,
                      "api_product_id": PID, "qty": 2}
        self.tx = {"user_id":200,"type":"Wallet Purchase","status":"Reserved","meta":{"order_id":100}}
        d.prepare(self.order,self.tx,{"currency":"USDT","unit_cost":"1.5"})
        self.saved=[]
        self.shop=SimpleNamespace(all_transactions=[self.tx],all_orders=[self.order],ADMIN_IDS=[500],
             now_dt=lambda: "now",_sync_manual_order_to_user=lambda o: None,_sync_transaction_to_user=lambda t: None,
             save_bot_state_strict=lambda: self.saved.append(copy.deepcopy(self.order)),
             order_support=SimpleNamespace(utc_now=lambda: datetime.datetime.now(datetime.timezone.utc)),
             update_user_profile=lambda uid: None,order_review_keyboard=lambda o: None)
        self.bot=SimpleNamespace(send_message=AsyncMock())

    async def test_pending_then_delivery_and_no_duplicate(self):
        order=self.order
        with patch.object(d,"_lookup",side_effect=d.DanteError("not_found")),patch.object(d,"_submit",return_value=oresponse(order)):
            await d.advance(self.shop,self.bot,P,order)
        self.assertEqual(order["status"],"Processing")
        self.assertGreaterEqual(order["dante_attempts"],1)
        with patch.object(d,"_lookup",return_value=oresponse(order,"delivered")),patch.object(d,"_submit") as submit:
            await d.advance(self.shop,self.bot,P,order)
            await d.advance(self.shop,self.bot,P,order)
            submit.assert_not_called()
        self.assertEqual(order["status"],"Completed")
        self.assertEqual(self.tx["meta"]["fulfillment_status"],"completed")
        self.assertEqual(order["delivered_items"],["ONLY CUSTOMER DELIVERY"])
        self.assertEqual(self.bot.send_message.await_count,2)
        self.assertTrue(any(o.get("delivered_items") for o in self.saved))

    async def test_timeout_keeps_ref_and_retries_same(self):
        order=self.order; calls=[]
        def submit(provider,o):
            calls.append(o["dante_ref"])
            if len(calls)==1: raise d.DanteError("transport_or_response_error",uncertain=True)
            return oresponse(o,"delivered")
        with patch.object(d,"_lookup",side_effect=d.DanteError("not_found")),patch.object(d,"_submit",side_effect=submit):
            await d.advance(self.shop,self.bot,P,order)
            self.assertEqual(order["status"],"Processing")
            self.assertEqual(self.bot.send_message.await_count,0)
            await d.advance(self.shop,self.bot,P,order)
        self.assertEqual(calls,[order["dante_ref"]]*2)
        self.assertEqual(order["status"],"Completed")

    async def test_mismatch_and_cancelled_held_for_review(self):
        with patch.object(d,"_lookup",return_value={**oresponse(self.order,"delivered"),"ref":"wrong"}),patch.object(d,"_submit") as submit:
            await d.advance(self.shop,self.bot,P,self.order)
            submit.assert_not_called()
        self.assertEqual(self.order["dante_state"],"review")
        self.assertNotIn("delivered_items",self.order)
        self.assertTrue(self.order["delivery_review_required"])

    async def test_no_submit_if_save_fails(self):
        self.shop.save_bot_state_strict=lambda: (_ for _ in ()).throw(RuntimeError("mock failure"))
        with patch.object(d,"_lookup") as lookup,patch.object(d,"_submit") as submit:
            await d.advance(self.shop,self.bot,P,self.order)
            lookup.assert_not_called()
            submit.assert_not_called()

    async def test_resume_after_telegram_failure(self):
        self.bot.send_message.side_effect=RuntimeError("mock failure")
        with patch.object(d,"_lookup",return_value=oresponse(self.order,"delivered")):
            await d.advance(self.shop,self.bot,P,self.order)
        self.assertEqual(self.order["dante_state"],"delivery")
        self.bot.send_message.side_effect=None
        with patch.object(d,"_lookup") as lookup,patch.object(d,"_submit") as submit:
            await d.advance(self.shop,self.bot,P,self.order)
            lookup.assert_not_called();submit.assert_not_called()
        self.assertEqual(self.order["dante_state"],"done")

    async def test_other_seller_and_refunded_unchanged(self):
        for changed in ({**self.order,"provider_id":"seller_3"},{**self.order,"refunded_amount":1}):
            with patch.object(d,"_lookup") as lookup:
                await d.advance(self.shop,self.bot,P,changed)
                lookup.assert_not_called()


    async def test_fast_poll_then_backoff(self):
        order=self.order
        with patch.object(d, "_lookup", side_effect=d.DanteError("not_found")), patch.object(d, "_submit", return_value=oresponse(order)),patch.object(d.time,"time",return_value=1000):
            await d.advance(self.shop,self.bot,P,order)
        self.assertEqual(order["dante_next_poll"],1005)
        with patch.object(d, "_lookup", return_value=oresponse(order)),patch.object(d, "_submit") as submit,patch.object(d.time,"time",return_value=1100):
            for _ in range(10):
                await d.advance(self.shop,self.bot,P,order)
            submit.assert_not_called()
        self.assertEqual(order["dante_next_poll"],1130)
        self.assertEqual(order["status"],"Processing")

    async def test_known_order_missing_ref_falls_back_without_post(self):
        order=self.order
        order.update(seller_order_code="provider-order-42")
        with patch.object(d,"_lookup",side_effect=[d.DanteError("not_found"),oresponse(order,"delivered")]) as lookup,patch.object(d,"_submit") as submit:
            await d.advance(self.shop,self.bot,P,order)
        self.assertEqual([call.args[1] for call in lookup.call_args_list],[order["dante_ref"],"provider-order-42"])
        submit.assert_not_called()
        self.assertEqual(order["status"],"Completed")

    async def test_known_order_two_missing_reads_no_second_purchase(self):
        self.order.update(seller_order_code="provider-order-42")
        with patch.object(d,"_lookup",side_effect=d.DanteError("not_found")) as lookup,patch.object(d,"_submit") as submit:
            await d.advance(self.shop,self.bot,P,self.order)
        self.assertEqual(lookup.call_count,2)
        submit.assert_not_called()
        self.assertEqual(self.order["status"],"Processing")
        self.assertEqual(self.order["dante_supplier_failures"],1)

    async def test_delivered_before_payload_retains_ref_and_polls(self):
        order=self.order
        empty=oresponse(order,"processing")
        empty.update(status="delivered",delivery=None)
        with patch.object(d,"_lookup",side_effect=[empty,oresponse(order,"delivered")]),patch.object(d,"_submit") as submit:
            await d.advance(self.shop,self.bot,P,order)
            self.assertEqual(order["seller_order_code"],"provider-order-42")
            self.assertEqual(order["status"],"Processing")
            self.bot.send_message.assert_not_awaited()
            await d.advance(self.shop,self.bot,P,order)
            submit.assert_not_called()
        self.assertEqual(order["status"],"Completed")
        self.assertEqual(order["delivered_items"],["ONLY CUSTOMER DELIVERY"])

    async def test_rate_limit_defers_no_submit(self):
        with patch.object(d,"_lookup",side_effect=d.DanteError("rate_limited",uncertain=True)),patch.object(d,"_submit") as submit,patch.object(d.time,"time",return_value=1000):
            await d.advance(self.shop,self.bot,P,self.order)
        submit.assert_not_called()
        self.assertGreaterEqual(self.order["dante_next_poll"],1030)

    async def test_chunk_cursor_and_receipt_retry_without_resend(self):
        order=self.order
        delivered=oresponse(order,"processing")
        delivered.update(status="delivered",delivery="A"*1800+"B"*10)
        calls=[]
        async def send(*args,**kwargs):
            calls.append(args[1])
            if len(calls) in (2,4):
                raise RuntimeError("temporary Telegram connection")
        self.bot.send_message.side_effect=send
        with patch.object(d,"_lookup",return_value=delivered) as lookup,patch.object(d,"_submit") as submit:
            await d.advance(self.shop,self.bot,P,order)
            self.assertEqual(order["dante_delivered_parts"],1)
            self.assertEqual(order["dante_state"],"delivery")
            self.assertEqual(order["dante_delivery_failures"],1)
            self.assertFalse(order.get("dante_admin_notice_pending"))
            await d.advance(self.shop,self.bot,P,order)
            self.assertEqual(order["dante_delivered_parts"],2)
            self.assertEqual(order["dante_state"],"delivery")
            await d.advance(self.shop,self.bot,P,order)
            lookup.assert_called_once()
            submit.assert_not_called()
        self.assertEqual(calls.count("A"*1800),1)
        self.assertEqual(calls.count("B"*10),2)
        self.assertEqual(order["status"],"Completed")
        self.assertTrue(order["dante_admin_notice_pending"])

    async def test_telegram_retry_after_respected(self):
        class RetryAfter(Exception):
            retry_after=45
        self.bot.send_message.side_effect=RetryAfter()
        with patch.object(d,"_lookup",return_value=oresponse(self.order,"delivered")),patch.object(d.time,"time",return_value=1000):
            await d.advance(self.shop,self.bot,P,self.order)
        self.assertEqual(self.order["dante_next_poll"],1046)
        self.assertEqual(self.order["status"],"Paid - Awaiting Delivery")

    async def test_admin_formatter_and_per_admin_ack_retry(self):
        order=self.order
        order.update(product="Spotify Premium",unit_price=2.5,total=5.0)
        with patch.object(d,"_lookup",return_value=oresponse(order,"delivered")):
            await d.advance(self.shop,self.bot,P,order)
        self.assertTrue(order["dante_admin_notice_pending"])
        self.shop.ADMIN_IDS=[500,501]
        self.shop.get_seller_api_provider=lambda _:P
        sends=[]
        async def send(*args, **kwargs):
            recipient=kwargs["chat_id"]
            sends.append(recipient)
            if recipient==501 and sends.count(501)==1:
                raise RuntimeError("mock admin network failure")
        self.bot.send_message=AsyncMock(side_effect=send)
        async def formatter(proxy,uid,o,mapping,qty,price,total,ref,count):
            self.assertEqual(uid,200);self.assertEqual(o["id"],100)
            self.assertEqual(mapping,{"provider_id":"seller_4","api_product_id":PID,"name":"Spotify Premium","api_cost":"1.5"})
            self.assertEqual((qty,price,total,ref,count),(2,2.5,5.0,"provider-order-42",2))
            for admin in self.shop.ADMIN_IDS:
                try: await proxy.send_message(chat_id=admin,text="API Product Sold",parse_mode="HTML")
                except RuntimeError: pass
        self.shop.notify_admin_api_purchase_success=AsyncMock(side_effect=formatter)
        timestamp=order["telegram_delivery_confirmed_at"]; tx_snapshot=copy.deepcopy(self.tx)
        await d.notify_admin_sale(self.shop,self.bot,order)
        self.assertTrue(order["dante_admin_notice_pending"])
        self.assertEqual(order["dante_admin_notified"],["500"])
        # Simulate a restart with the saved order; successful recipient isn't replayed.
        order=copy.deepcopy(order);self.shop.all_orders=[order]
        await d.notify_admin_sale(self.shop,self.bot,order)
        await d.notify_admin_sale(self.shop,self.bot,order)
        self.assertEqual(sends,[500,501,501])
        self.assertFalse(order["dante_admin_notice_pending"])
        self.assertEqual(order["telegram_delivery_confirmed_at"],timestamp)
        self.assertEqual(self.tx,tx_snapshot)

    async def test_actual_production_formatter_contains_sale_profit_not_credentials(self):
        # Exercise the real existing notifier, not a replacement format.
        import html
        source=pathlib.Path(__file__).with_name("bot.py").read_text()
        tree=ast.parse(source)
        node=next(n for n in tree.body if isinstance(n,ast.AsyncFunctionDef) and n.name=="notify_admin_api_purchase_success")
        scope={"asyncio":asyncio,"fetch_buyer_api_balance":lambda pid:{"balance":7.3,"walletCurrency":"USDT"},
               "mapping_provider_id":lambda m:m["provider_id"],"get_user_profile":lambda uid:{"username":"fake_user","first_name":"Test"},
               "_buyer_api_numeric_value":lambda value:float(value) if value is not None else None,
               "format_money":lambda value:f"${float(value):.2f}","_format_buyer_api_value":str,
               "escape_html":lambda value:html.escape(str(value)),"seller_api_provider_name":lambda pid:"Dante Hub",
               "api_mapping_display_name":lambda m:m["name"],"get_seller_api_provider_status":lambda pid:{"low_balance_threshold":5},
               "ADMIN_IDS":[500]}
        exec(compile(ast.Module(body=[node],type_ignores=[]),"<production notifier>","exec"),scope)
        self.shop.notify_admin_api_purchase_success=scope["notify_admin_api_purchase_success"]
        self.order.update(product="Spotify Premium",unit_price=2.5,total=5.0)
        with patch.object(d,"_lookup",return_value=oresponse(self.order,"delivered")):
            await d.advance(self.shop,self.bot,P,self.order)
        await d.notify_admin_sale(self.shop,self.bot,self.order)
        text=self.bot.send_message.call_args.kwargs["text"]
        for expected in ("API Product Sold","Dante Hub","Spotify Premium","Estimated profit: $2.00","7.3 USDT","provider-order-42","Status: Completed"):
            self.assertIn(expected,text)
        self.assertNotIn("ONLY CUSTOMER DELIVERY",text)
        self.assertNotIn(P["api_key"],text)
        self.assertFalse(self.order["dante_admin_notice_pending"])

    async def test_admin_retry_after_honors_telegram_backoff(self):
        order=self.order
        order.update(product="Example",unit_price=2,total=4)
        with patch.object(d,"_lookup",return_value=oresponse(order,"delivered")):
            await d.advance(self.shop,self.bot,P,order)
        class RetryAfter(Exception):
            retry_after=60
        self.shop.ADMIN_IDS=[500,501]
        self.bot.send_message=AsyncMock(side_effect=RetryAfter())
        async def format_notice(proxy,*args):
            for admin in self.shop.ADMIN_IDS:
                try: await proxy.send_message(chat_id=admin,text="API Product Sold")
                except RetryAfter: pass
        self.shop.notify_admin_api_purchase_success=format_notice
        with patch.object(d.time,"time",return_value=1000):
            await d.notify_admin_sale(self.shop,self.bot,order)
        self.bot.send_message.assert_awaited_once()
        self.assertGreaterEqual(order["dante_admin_notice_due"],1061)
        self.assertTrue(order["dante_admin_notice_pending"])

    async def test_old_completed_orders_and_other_providers_not_notified(self):
        self.shop.notify_admin_api_purchase_success=AsyncMock()
        for changes in ({"dante_state":"done","status":"Completed"},
                        {"dante_state":"done","status":"Completed","dante_admin_notice_pending":True,"provider_id":"seller_3"},
                        {"dante_state":"done","status":"Completed","dante_admin_notice_pending":True,"refunded_amount":1}):
            await d.notify_admin_sale(self.shop,self.bot,{**self.order,**changes})
        self.shop.notify_admin_api_purchase_success.assert_not_awaited()
        self.bot.send_message.assert_not_awaited()

    async def test_saved_delivery_retries_with_supplier_disabled(self):
        order=self.order
        order.update(dante_state="delivery",status="Paid - Awaiting Delivery",delivered_items=["SAVED"],dante_delivered_parts=0,product="Example",unit_price=2,total=4)
        self.shop.get_seller_api_provider=lambda _: {**P,"enabled":False}
        self.shop.notify_admin_api_purchase_success=AsyncMock()
        context=SimpleNamespace(job=SimpleNamespace(data=self.shop),bot=self.bot)
        with patch.object(d,"_lookup") as lookup,patch.object(d,"_submit") as submit:
            await d.reconcile_job(context)
        lookup.assert_not_called();submit.assert_not_called()
        self.assertEqual(order["status"],"Completed")
        self.shop.notify_admin_api_purchase_success.assert_awaited_once()

    async def test_job_parallelizes_independent_orders(self):
        first=self.order
        second=copy.deepcopy(first);second["id"]=101
        self.shop.all_orders=[first,second]
        self.shop.get_seller_api_provider=lambda _: P
        context=SimpleNamespace(job=SimpleNamespace(data=self.shop),bot=self.bot)
        both=asyncio.Event();started=[]
        async def simulate(shop,bot,provider,order):
            started.append(order["id"])
            if len(started)==2:both.set()
            await asyncio.wait_for(both.wait(),1)
        with patch.object(d,"advance",side_effect=simulate):
            await d.reconcile_job(context)
        self.assertEqual(set(started),{100,101})

class Wiring(unittest.TestCase):
    def test_atomic_reference_and_dispatch(self):
        source=pathlib.Path(__file__).with_name("bot.py").read_text()
        tree=ast.parse(source)
        funcs={n.name:ast.get_source_segment(source,n) for n in tree.body if isinstance(n,(ast.FunctionDef,ast.AsyncFunctionDef)) and n.name in {"reserve_mapped_wallet_purchase","process_api_shop_purchase","validate_api_shop_purchase","purchase_buyer_api_product","_seller_api_purchase_mapped"}}
        self.assertLess(funcs["reserve_mapped_wallet_purchase"].index("dantehub_api.prepare("),funcs["reserve_mapped_wallet_purchase"].index("commit_wallet_request("))
        self.assertLess(funcs["process_api_shop_purchase"].index("dantehub_api.checkout("),funcs["process_api_shop_purchase"].index("reserve_mapped_wallet_purchase("))
        self.assertIn('provider_type == "dantehub_v1"', funcs["purchase_buyer_api_product"])
        self.assertLess(funcs["_seller_api_purchase_mapped"].index("dantehub_api.PROVIDER_TYPE"),funcs["_seller_api_purchase_mapped"].index("deduct_seller_api_client_balance("))
