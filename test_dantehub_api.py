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


class Wiring(unittest.TestCase):
    def test_atomic_reference_and_dispatch(self):
        source=pathlib.Path(__file__).with_name("bot.py").read_text()
        tree=ast.parse(source)
        funcs={n.name:ast.get_source_segment(source,n) for n in tree.body if isinstance(n,(ast.FunctionDef,ast.AsyncFunctionDef)) and n.name in {"reserve_mapped_wallet_purchase","process_api_shop_purchase","validate_api_shop_purchase","purchase_buyer_api_product","_seller_api_purchase_mapped"}}
        self.assertLess(funcs["reserve_mapped_wallet_purchase"].index("dantehub_api.prepare("),funcs["reserve_mapped_wallet_purchase"].index("commit_wallet_request("))
        self.assertLess(funcs["process_api_shop_purchase"].index("dantehub_api.checkout("),funcs["process_api_shop_purchase"].index("reserve_mapped_wallet_purchase("))
        self.assertIn('provider_type == "dantehub_v1"', funcs["purchase_buyer_api_product"])
        self.assertLess(funcs["_seller_api_purchase_mapped"].index("dantehub_api.PROVIDER_TYPE"),funcs["_seller_api_purchase_mapped"].index("deduct_seller_api_client_balance("))
