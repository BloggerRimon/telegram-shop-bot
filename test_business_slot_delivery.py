"""Offline contract tests, using only fake customer data and fake supplier calls."""
import ast
import asyncio
import copy
from datetime import datetime, timezone
import io
from pathlib import Path
import re
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch

import business_slot_delivery as b


class BuyerAPIError(Exception):
    def __init__(self, message, category="unknown", order_code="", safe_diagnostic=""):
        super().__init__(message)
        self.category, self.order_code = category, order_code


def new_shop(emails=("client@example.com",)):
    order = {"id": 42, "user_id": 99, "provider_id": "default", "qty": len(emails),
             "status": "pending_support", "api_product_id": "business", "total": 6 * len(emails)}
    tx = {"id": 13, "user_id": 99, "status": "Reserved", "type": "Wallet Purchase",
          "meta": {"order_id": 42}, "amount": order["total"]}
    shop = SimpleNamespace(
        PUBLIC_SITE_URL="https://test.example", SELLER_ONE_BUSINESS_API_ID="business",
        all_orders=[order], all_transactions=[tx], user_orders={99:[copy.deepcopy(order)]},
        user_transactions={99:[copy.deepcopy(tx)]}, user_wallet={99: 10.0},
        topup_credit_lock=threading.RLock(), now_dt=lambda:datetime.now(timezone.utc),
        order_support=SimpleNamespace(utc_now=lambda:datetime.now(timezone.utc)),
        is_valid_customer_email=lambda email:"@" in email, save_bot_state_strict=Mock(),
        BuyerAPIError=BuyerAPIError, ADMIN_IDS=[101], user_state={},
        update_user_profile=Mock(), order_review_keyboard=lambda order:None,
        notify_admin_api_purchase_failure=AsyncMock(),
        is_admin_business_invite=lambda mapping:False,
        seller_one_business_checkout_id=lambda mapping: mapping.get("api_product_id", "business"))
    def sync_order(o):
        shop.user_orders[99][0] = copy.deepcopy(o)
    def sync_tx(t):
        shop.user_transactions[99][0] = copy.deepcopy(t)
    shop._sync_manual_order_to_user = sync_order
    shop._sync_transaction_to_user = sync_tx
    return shop, order, tx


def payload(ref="API_ORDER_42", email="client@example.com", **overrides):
    return dict(success=True, event="order_completed", status="completed", orderCode=ref,
                email=email, **overrides)


class ContractTests(unittest.TestCase):
    def test_documented_receipt_is_processing(self):
        self.assertEqual(b.parse_purchase({"success":True, "orderCode":"API_ORDER_42"}),
                         {"order_code":"API_ORDER_42", "activation_status":"pending_approval"})
    def test_nested_verified_receipt(self):
        self.assertEqual(b.parse_purchase({"success":True,"data":{"order":{"orderCode":"A","status":"completed"}}}),
                         {"order_code":"A","activation_status":"invite_sent"})
    def test_unverified_receipt_never_completed(self):
        for p in ({}, {"success":False,"orderCode":"A","status":"completed"},
                  {"success":True,"status":"completed"}, {"success":True,"id":"A"},
                  {"success":True,"orderCode":"A","status":"refunded"},
                  {"success":True,"orderCode":"A","data":{"orderCode":"B"}},
                  {"success":1,"orderCode":"A"},
                  {"success":True,"orderCode":"A","data":{"success":False}}):
            with self.subTest(p=p):
                self.assertIsNone(b.parse_purchase(p))
    def test_no_reference_from_generic_id(self):
        self.assertEqual(b.order_reference({"id":"A"}), "")
    def test_numeric_supplier_reference(self):
        self.assertEqual(b.parse_purchase({"success": True, "orderCode": 19801, "accounts": []}),
                         {"order_code":"19801","activation_status":"pending_approval"})
        self.assertEqual(b.valid_reference(True), "")
        self.assertEqual(b.valid_reference(-1), "")

    def test_supplier_slot_classification(self):
        for name in ("SLOT CHAT GPT BUSINESS (BH24H)", "ChatGPT Business Slot", "ChatGPT Business 1 Month"):
            with self.subTest(name=name):
                self.assertTrue(b.is_supplier_business_slot({"name":name,"is_slot_product":True,
                                                           "requires_customer_email":True}))
        for mapping in (
            {"name":"ChatGPT Plus Slot", "is_slot_product":True},
            {"name":"Spotify Slot", "is_slot_product":True},
            {"name":"ChatGPT Business", "is_slot_product":False, "requires_customer_email":False},
            {"name":"Spotify", "custom_name":"Slot ChatGPT Business", "is_slot_product":True},
            {"name":"Slot ChatGPT Business", "is_slot_product":"false","requires_customer_email":"false"},
        ):
            self.assertFalse(b.is_supplier_business_slot(mapping), mapping)

    def test_all_supplier_slot_metadata_independent_of_brand(self):
        for mapping in (
            {"name":"Slot Gemini AI Pro 5TB 6 Months (24H Warranty)","is_slot_product":True},
            {"name":"Gemini AI Pro","isSlotProduct":1,"requiresCustomerEmail":True},
            {"name":"SLOT GEMINI AI PRO FAMILY 6 MONTHS","requires_customer_email":"true"},
            {"name":"Spotify Family","is_slot_product":"yes"},
            {"name":"Future product","isSlotProduct":"slot"},
            {"name":"New Family Activation","is_slot_product":True,"requires_customer_email":False},
        ):
            self.assertTrue(b.is_supplier_invitation_slot(mapping),mapping)
        for mapping in (
            {"name":"Gemini Random Account","requires_customer_email":True},
            {"name":"Netflix account","custom_name":"Slot Netflix","buyer_input":"email"},
            {"name":"ChatGPT Plus Slot","is_slot_product":False,"requires_customer_email":False},
            {"name":"Product","isSlotProduct":"no"},
            {"name":"Slot","buyer_input":"email"},
            None,
        ):
            self.assertFalse(b.is_supplier_invitation_slot(mapping),mapping)

    def test_explicit_ref_alias(self):
        self.assertEqual(b.order_reference({"data":{"order_id":"A"}}), "A")
    def test_invalid_reference(self):
        self.assertEqual(b.order_reference({"orderCode":"<html>"}), "")


class StateTests(unittest.TestCase):
    def setUp(self):
        self.shop,self.order,self.tx=new_shop()
        self.url=b.prepare(self.shop,self.order,self.tx,["client@example.com"])[0]
        self.token=self.url.rsplit("/",1)[1]
    def complete(self, **kw):
        return b.apply_webhook(self.shop,self.token,payload(**kw))
    def test_prepared_durably_before_post(self):
        self.shop.save_bot_state_strict.assert_called_once()
        self.assertNotIn(self.token,repr(self.order))
        self.assertEqual(self.order["status"],"pending_support")
        self.assertEqual(self.tx["meta"]["fulfillment_status"],"pending_support")
        self.assertEqual(self.shop.user_orders[99][0],self.order)
        self.assertEqual(self.shop.user_wallet,{99:10.0})
    def test_valid_callback(self):
        b.record_purchase(self.shop,self.order,0,{"order_code":"API_ORDER_42","activation_status":"pending_approval"})
        self.assertEqual(self.complete()[0],200)
        self.assertEqual(self.order["status"],"Invite Sent")
        self.assertEqual(self.tx["meta"]["fulfillment_status"],"completed")
        self.assertEqual(self.shop.user_orders[99][0],self.order)
        self.assertEqual(self.shop.user_transactions[99][0],self.tx)
        self.assertTrue(self.order["support_delivered_at"])
        self.assertTrue(self.order["business_slot_notice_pending"])
        self.assertEqual(self.shop.user_wallet,{99:10.0})
    def test_callback_before_response_never_regresses(self):
        self.complete()
        b.record_purchase(self.shop,self.order,0,error=BuyerAPIError("timeout"))
        self.assertEqual(self.order["status"],"Invite Sent")
    def test_uncertain_response_then_completion(self):
        b.record_purchase(self.shop,self.order,0,error=BuyerAPIError("response not accepted","unknown","API_ORDER_42"))
        self.assertEqual(self.order["status"],"pending_support")
        self.assertEqual(self.complete()[0],200)
        self.assertNotIn("delivery_review_required",self.order)
        self.assertNotIn("failure_category",self.order)
    def test_unknown_reference_then_authenticated_completion(self):
        b.record_purchase(self.shop,self.order,0,error=BuyerAPIError("timeout","timeout"))
        self.assertEqual(self.complete()[0],200)
    def test_exact_order_code_required(self):
        b.record_purchase(self.shop,self.order,0,{"order_code":"DIFFERENT","activation_status":"pending_approval"})
        self.assertEqual(self.complete()[0],409)
        self.assertEqual(self.order["status"],"Processing")
    def test_wrong_email_no_changes(self):
        old=copy.deepcopy(self.order)
        self.assertEqual(self.complete(email="someone@example.com")[0],409)
        self.assertEqual(self.order,old)
    def test_token_reject(self):
        self.assertEqual(b.apply_webhook(self.shop,"A"*43,payload())[0],404)
        self.assertEqual(self.order["status"],"pending_support")
    def test_event_reject(self):
        p=payload();p["status"]="pending"
        self.assertEqual(b.apply_webhook(self.shop,self.token,p)[0],400)
    def test_duplicate_callback_no_duplicate_state_save(self):
        self.complete()
        count=self.shop.save_bot_state_strict.call_count
        self.assertEqual(self.complete()[0],200)
        self.assertEqual(self.shop.save_bot_state_strict.call_count,count)
    def test_refunded_order_never_reopened(self):
        self.order["status"]="Cancelled & Refunded"
        self.assertEqual(self.complete()[0],409)
    def test_admin_resolution_never_overwritten(self):
        self.order["admin_resolution"]={"kind":"refund"}
        self.assertEqual(self.complete()[0],409)
    def test_refund_flag_never_ignored(self):
        self.order["refunded_amount"]=6
        self.assertEqual(self.complete()[0],409)
    def test_database_failure_rolls_back(self):
        old=copy.deepcopy(self.order);tx=copy.deepcopy(self.tx)
        self.shop.save_bot_state_strict.side_effect=RuntimeError()
        self.assertEqual(self.complete()[0],503)
        self.assertEqual(self.order,old)
        self.assertEqual(self.tx,tx)
        self.assertEqual(self.shop.user_orders[99][0],old)
        self.shop.save_bot_state_strict.side_effect=None
        self.assertEqual(self.complete()[0],200)
    def test_restart_with_deserialized_order_and_tx(self):
        self.shop.all_orders=copy.deepcopy(self.shop.all_orders)
        self.shop.all_transactions=copy.deepcopy(self.shop.all_transactions)
        self.assertEqual(self.complete()[0],200)
        self.assertEqual(self.shop.all_orders[0]["status"],"Invite Sent")
        self.assertEqual(self.shop.user_orders[99][0]["status"],"Invite Sent")
    def test_missing_transaction_no_completion(self):
        self.shop.all_transactions=[]
        self.assertEqual(self.complete()[0],409)
    def test_old_order_no_token_cannot_be_completed(self):
        self.shop.all_orders[0].pop("business_slot_attempts")
        self.assertEqual(self.complete()[0],404)
    def test_multi_email_all_must_complete(self):
        emails=["a@example.com","b@example.com"]
        shop,order,tx=new_shop(emails)
        urls=b.prepare(shop,order,tx,emails)
        tokens=[url.rsplit("/",1)[1] for url in urls]
        self.assertEqual(b.apply_webhook(shop,tokens[0],payload("A",emails[0]))[0],200)
        self.assertEqual(order["status"],"pending_support")
        self.assertEqual(b.apply_webhook(shop,tokens[1],payload("A",emails[1]))[0],409)
        self.assertEqual(b.apply_webhook(shop,tokens[1],payload("B",emails[1]))[0],200)
        self.assertEqual(order["status"],"Invite Sent")
        self.assertEqual(order["seller_order_codes"],["A","B"])
    def test_prepare_failure_never_persists_token(self):
        shop,order,tx=new_shop()
        shop.save_bot_state_strict.side_effect=RuntimeError()
        with self.assertRaises(RuntimeError):
            b.prepare(shop,order,tx,["client@example.com"])
        self.assertNotIn("business_slot_attempts",order)
        self.assertEqual(tx["status"],"Reserved")
    def test_duplicate_prepare_rejected(self):
        with self.assertRaises(ValueError):
            b.prepare(self.shop,self.order,self.tx,["client@example.com"])


class FlowTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        b._NOTICE_IN_FLIGHT.clear()
        b._NOTICE_RETRY_AT.clear()
        b._ADMIN_NOTICE_IN_FLIGHT.clear()
        b._ADMIN_NOTICE_RETRY_AT.clear()
        self.shop,self.order,self.tx=new_shop()
        self.bot=SimpleNamespace(send_message=AsyncMock())
        self.context=SimpleNamespace(bot=self.bot)
    async def checkout(self, supplier):
        self.shop.purchase_buyer_api_product=Mock(side_effect=supplier)
        return await b.checkout(self.shop,self.context,{},self.order,self.tx,["client@example.com"])
    async def test_pending_then_webhook_and_notification(self):
        def supplier(product, qty, email, provider, webhook_url):
            self.assertEqual((product,qty,email,provider),("business",1,"client@example.com","default"))
            self.assertIn("token_hash",self.order["business_slot_attempts"][0])
            self.token=webhook_url.rsplit("/",1)[1]
            return {"order_code":"API_ORDER_42","activation_status":"pending_approval"}
        self.assertTrue(await self.checkout(supplier))
        self.assertIn("confirmed",self.bot.send_message.call_args_list[0].args[1])
        self.assertEqual(self.shop.purchase_buyer_api_product.call_count,1)
        self.assertEqual(b.apply_webhook(self.shop,self.token,payload())[0],200)
        jobctx=SimpleNamespace(job=SimpleNamespace(data=self.shop),bot=self.bot)
        await b.notify_job(jobctx)
        await b.notify_job(jobctx)
        self.assertEqual(b.apply_webhook(self.shop,self.token,payload())[0],200)
        await b.notify_job(jobctx)
        notices=[c for c in self.bot.send_message.call_args_list if "Order Completed!" in c.args[1]]
        self.assertEqual(len(notices),1)
        self.assertEqual(notices[0].args[0],99)
        self.assertFalse(self.order["business_slot_notice_pending"])
        self.assertEqual(self.shop.user_wallet,{99:10.0})
    async def test_new_slot_exact_id_and_ordered_customer_notices(self):
        def supplier(product, qty, email, provider, webhook_url):
            self.assertEqual(product,"new-slot-19801")
            self.assertEqual(self.order["supplier_product_id"], "new-slot-19801")
            self.assertEqual(b.apply_webhook(self.shop, webhook_url.rsplit("/",1)[1],payload(ref=19801))[0],200)
            return {"order_code":"19801","activation_status":"pending_approval"}
        self.shop.purchase_buyer_api_product=Mock(side_effect=supplier)
        self.assertTrue(await b.checkout(self.shop,self.context,{"api_product_id":"new-slot-19801"},
                                         self.order,self.tx,["client@example.com"]))
        customer = [c.args[1] for c in self.bot.send_message.call_args_list if c.args[0]==99]
        self.assertEqual(len(customer),2)
        self.assertIn("confirmed!",customer[0])
        self.assertIn("Order Completed!",customer[1])
        self.assertEqual(self.order["status"],"Invite Sent")
        self.assertEqual(self.shop.purchase_buyer_api_product.call_count,1)

    async def test_restart_pending_confirmation_and_completion(self):
        url=b.prepare(self.shop,self.order,self.tx,["client@example.com"])[0]
        b.apply_webhook(self.shop,url.rsplit("/",1)[1],payload())
        self.bot.send_message.side_effect=[RuntimeError(),None,None,None]
        await b.send_completion(self.shop,self.bot,self.order)
        self.assertTrue(self.order["business_slot_confirmation_pending"])
        self.assertTrue(self.order["business_slot_notice_pending"])
        self.shop.all_orders=copy.deepcopy(self.shop.all_orders)
        self.shop.all_transactions=copy.deepcopy(self.shop.all_transactions)
        b._NOTICE_RETRY_AT.clear()
        ctx=SimpleNamespace(job=SimpleNamespace(data=self.shop),bot=self.bot)
        await b.notify_job(ctx)
        await b.notify_job(ctx)
        self.assertFalse(self.shop.all_orders[0]["business_slot_confirmation_pending"])
        self.assertFalse(self.shop.all_orders[0]["business_slot_notice_pending"])
        self.assertEqual(self.bot.send_message.call_count,4)
        self.assertIn("confirmed!",self.bot.send_message.call_args_list[1].args[1])
        self.assertIn("Order Completed!",self.bot.send_message.call_args_list[2].args[1])

    async def test_error_customer_not_told_failed(self):
        def supplier(*args,**kwargs):
            self.token=kwargs["webhook_url"].rsplit("/",1)[1]
            raise BuyerAPIError("supplier response error","unknown","API_ORDER_42")
        self.assertFalse(await self.checkout(supplier))
        self.assertIn("do not reorder",self.bot.send_message.call_args_list[0].args[1])
        self.assertEqual(b.apply_webhook(self.shop,self.token,payload())[0],200)
        await b.send_completion(self.shop,self.bot,self.order)
        self.assertEqual(self.order["status"],"Invite Sent")
        self.assertEqual(self.shop.purchase_buyer_api_product.call_count,1)
    async def test_prepare_persistence_failure_sends_no_purchase(self):
        self.shop.save_bot_state_strict.side_effect=RuntimeError()
        self.assertFalse(await self.checkout(lambda *a,**kw:None))
        self.shop.purchase_buyer_api_product.assert_not_called()
    async def test_immediate_success_notice_once(self):
        self.assertTrue(await self.checkout(lambda *a,**kw:{"order_code":"API_ORDER_42","activation_status":"invite_sent"}))
        await b.send_completion(self.shop,self.bot,self.order)
        self.assertEqual(sum("Order Completed!" in c.args[1] for c in self.bot.send_message.call_args_list),1)
    async def test_notification_failure_retried(self):
        url=b.prepare(self.shop,self.order,self.tx,["client@example.com"])[0]
        b.apply_webhook(self.shop,url.rsplit("/",1)[1],payload())
        self.bot.send_message.side_effect=[RuntimeError(),None,None]
        await b.send_completion(self.shop,self.bot,self.order)
        self.assertTrue(self.order["business_slot_notice_pending"])
        b._NOTICE_RETRY_AT.clear()
        await b.send_completion(self.shop,self.bot,self.order)
        self.assertFalse(self.order["business_slot_notice_pending"])
        self.assertEqual(self.bot.send_message.call_count,3)
    async def test_concurrent_notice_no_duplicate(self):
        url=b.prepare(self.shop,self.order,self.tx,["client@example.com"])[0]
        b.apply_webhook(self.shop,url.rsplit("/",1)[1],payload())
        async def send(*args,**kw):
            await asyncio.sleep(0.01)
        self.bot.send_message.side_effect=send
        await asyncio.gather(b.send_completion(self.shop,self.bot,self.order),
                             b.send_completion(self.shop,self.bot,self.order))
        self.assertEqual(self.bot.send_message.call_count,2)

    async def test_admin_receipt_exact_order_email_supplier_id(self):
        self.assertTrue(await self.checkout(lambda *a,**kw:
            {"order_code":"19801","activation_status":"pending_approval"}))
        notices = [c.args[1] for c in self.bot.send_message.call_args_list if c.args[0] == 101]
        self.assertEqual(len(notices), 1)
        for expected in ("Shop order: #42", "Activation email: client@example.com",
                         "Seller 1 order: #19801", "Customer Telegram ID: 99",
                         "Quantity: 1", "Accepted — awaiting invitation"):
            self.assertIn(expected, notices[0])
        self.assertNotIn("token_hash", notices[0])
        self.assertTrue(self.order["business_slot_admin_notices"]["101"])
        self.assertEqual(self.shop.user_orders[99][0]["business_slot_admin_notices"],
                         self.order["business_slot_admin_notices"])
        await b.send_admin_receipt(self.shop,self.bot,self.order)
        self.assertEqual(sum(c.args[0] == 101 for c in self.bot.send_message.call_args_list), 1)
        self.shop.notify_admin_api_purchase_failure.assert_not_awaited()

    async def test_admin_receipt_late_reference_and_restart_deduplicated(self):
        def supplier(*args, **kwargs):
            self.token = kwargs["webhook_url"].rsplit("/",1)[1]
            raise BuyerAPIError("timeout","unknown")
        self.assertFalse(await self.checkout(supplier))
        notices = [c.args[1] for c in self.bot.send_message.call_args_list if c.args[0] == 101]
        self.assertEqual(len(notices),1)
        self.assertIn("Not returned yet",notices[0])
        self.assertIn("Activation email: client@example.com",notices[0])
        self.assertIn("Needs review",notices[0])
        self.shop.all_orders = copy.deepcopy(self.shop.all_orders)
        self.shop.all_transactions = copy.deepcopy(self.shop.all_transactions)
        self.assertEqual(b.apply_webhook(self.shop,self.token,payload(ref=19801))[0],200)
        ctx=SimpleNamespace(job=SimpleNamespace(data=self.shop),bot=self.bot)
        await b.notify_job(ctx)
        await b.notify_job(ctx)
        self.assertEqual(b.apply_webhook(self.shop,self.token,payload(ref=19801))[0],200)
        await b.notify_job(ctx)
        notices = [c.args[1] for c in self.bot.send_message.call_args_list if c.args[0] == 101]
        self.assertEqual(len(notices),2)
        self.assertIn("ORDER UPDATE",notices[1])
        self.assertIn("Seller 1 order: #19801",notices[1])
        self.assertIn("Invite sent",notices[1])
        self.assertEqual(self.shop.purchase_buyer_api_product.call_count,1)
        customer = [c.args[1] for c in self.bot.send_message.call_args_list if c.args[0] == 99]
        self.assertIn("confirmed!",customer[-2])
        self.assertIn("Order Completed!",customer[-1])
        self.assertEqual(self.shop.user_wallet,{99:10.0})

    async def test_admin_receipt_per_admin_retry_and_no_customer_interference(self):
        self.shop.ADMIN_IDS = [101,102]
        async def send(recipient, message, **kw):
            if recipient == 102:
                raise RuntimeError("unavailable")
        self.bot.send_message.side_effect = send
        self.assertTrue(await self.checkout(lambda *a,**kw:
            {"order_code":"19801","activation_status":"invite_sent"}))
        self.assertEqual(set(self.order["business_slot_admin_notices"]),{"101"})
        self.assertFalse(self.order["business_slot_notice_pending"])
        self.bot.send_message.side_effect = None
        b._ADMIN_NOTICE_RETRY_AT.clear()
        await asyncio.gather(b.send_admin_receipt(self.shop,self.bot,self.order),
                             b.send_admin_receipt(self.shop,self.bot,self.order))
        self.assertEqual(set(self.order["business_slot_admin_notices"]),{"101","102"})
        recipients = [c.args[0] for c in self.bot.send_message.call_args_list]
        self.assertEqual(recipients.count(99),2)
        self.assertEqual(recipients.count(101),1)
        self.assertEqual(recipients.count(102),2)

    async def test_admin_receipt_pairs_multiple_emails_with_reference(self):
        shop,order,tx = new_shop(("first@example.com","second@example.com"))
        shop.purchase_buyer_api_product = Mock(side_effect=[
            {"order_code":"19801","activation_status":"pending_approval"},
            {"order_code":"19802","activation_status":"invite_sent"}])
        self.assertTrue(await b.checkout(shop,self.context,{},order,tx,order.get("activation_emails",
                                         ["first@example.com","second@example.com"])))
        receipt = [c.args[1] for c in self.bot.send_message.call_args_list if c.args[0]==101]
        self.assertEqual(len(receipt),1)
        self.assertIn("Activation email (1): first@example.com\nSeller 1 order (1): #19801",receipt[0])
        self.assertIn("Activation email (2): second@example.com\nSeller 1 order (2): #19802",receipt[0])

    async def test_no_retroactive_admin_notification_for_old_orders(self):
        url=b.prepare(self.shop,self.order,self.tx,["client@example.com"])[0]
        self.order.pop("business_slot_admin_notice_version")
        b.apply_webhook(self.shop,url.rsplit("/",1)[1],payload())
        ctx=SimpleNamespace(job=SimpleNamespace(data=self.shop),bot=self.bot)
        await b.notify_job(ctx)
        self.assertEqual([c.args[0] for c in self.bot.send_message.call_args_list],[99,99])

    async def test_gemini_pending_receipt_then_invite_with_exact_names_and_refs(self):
        name="Slot Gemini AI Pro 5TB 6 Months (24H Warranty)"
        mapping={"api_product_id":"gemini-six-months","name":name,"is_slot_product":True}
        self.order.update(product=name,total=4.5)
        def supplier(product,qty,email,provider,webhook_url):
            self.assertEqual((product,qty,email,provider),("gemini-six-months",1,"client@example.com","default"))
            self.token=webhook_url.rsplit("/",1)[1]
            self.assertEqual(self.order["seller_one_slot_product_name"],name)
            return {"order_code":"19892","activation_status":"pending_approval"}
        self.shop.purchase_buyer_api_product=Mock(side_effect=supplier)
        self.assertTrue(await b.checkout(self.shop,self.context,mapping,self.order,self.tx,["client@example.com"]))
        self.assertEqual(self.order["status"],"Processing")
        self.assertEqual(self.order["seller_order_code"],"19892")
        self.assertNotIn("failure_category",self.order)
        self.assertNotIn("delivery_review_required",self.order)
        self.assertEqual(self.tx["meta"]["fulfillment_status"],"processing")
        self.assertEqual(self.shop.user_wallet,{99:10.0})
        buyer=[c.args[1] for c in self.bot.send_message.call_args_list if c.args[0]==99]
        admin=[c.args[1] for c in self.bot.send_message.call_args_list if c.args[0]==101]
        self.assertEqual(len(buyer),1)
        self.assertIn(name,buyer[0])
        self.assertIn("confirmed!",buyer[0])
        self.assertNotIn("ChatGPT",buyer[0])
        self.assertEqual(len(admin),1)
        for line in ("NEW SLOT ORDER","Shop order: #42","Seller 1 order: #19892",
                     name,"Activation email: client@example.com"):
            self.assertIn(line,admin[0])
        self.assertEqual(b.apply_webhook(self.shop,self.token,payload(ref=19892))[0],200)
        ctx=SimpleNamespace(job=SimpleNamespace(data=self.shop),bot=self.bot)
        await b.notify_job(ctx)
        self.assertEqual(b.apply_webhook(self.shop,self.token,payload(ref=19892))[0],200)
        await b.notify_job(ctx)
        buyer=[c.args[1] for c in self.bot.send_message.call_args_list if c.args[0]==99]
        self.assertEqual(len(buyer),2)
        self.assertIn(name,buyer[1])
        self.assertIn("activation invitation has been sent",buyer[1])
        self.assertNotIn("workspace",buyer[1])
        self.assertEqual(self.order["status"],"Invite Sent")
        self.assertEqual(self.tx["meta"]["fulfillment_status"],"completed")
        self.assertEqual(self.shop.purchase_buyer_api_product.call_count,1)

    async def test_generic_slot_late_callback_after_timeout_survives_restart(self):
        mapping={"api_product_id":"future-sku","name":"Future Slot","isSlotProduct":True}
        def supplier(*args,**kw):
            self.token=kw["webhook_url"].rsplit("/",1)[1]
            raise BuyerAPIError("timeout","timeout")
        self.shop.purchase_buyer_api_product=Mock(side_effect=supplier)
        self.assertFalse(await b.checkout(self.shop,self.context,mapping,self.order,self.tx,["client@example.com"]))
        admin=[c.args[1] for c in self.bot.send_message.call_args_list if c.args[0]==101]
        self.assertIn("Future Slot",admin[0])
        self.assertIn("Not returned yet",admin[0])
        self.shop.all_orders=copy.deepcopy(self.shop.all_orders)
        self.shop.all_transactions=copy.deepcopy(self.shop.all_transactions)
        self.assertEqual(b.apply_webhook(self.shop,self.token,payload(ref=19892))[0],200)
        ctx=SimpleNamespace(job=SimpleNamespace(data=self.shop),bot=self.bot)
        await b.notify_job(ctx)
        await b.notify_job(ctx)
        admin=[c.args[1] for c in self.bot.send_message.call_args_list if c.args[0]==101]
        self.assertEqual(len(admin),2)
        self.assertIn("SLOT ORDER UPDATE",admin[1])
        self.assertIn("Seller 1 order: #19892",admin[1])
        self.assertIn("Future Slot",admin[1])
        buyer=[c.args[1] for c in self.bot.send_message.call_args_list if c.args[0]==99]
        self.assertEqual(len(buyer),3)
        self.assertIn("Future Slot",buyer[-1])
        self.assertEqual(self.shop.purchase_buyer_api_product.call_count,1)


class HTTPTests(unittest.TestCase):
    def make_handler(self, raw, size=None):
        return SimpleNamespace(headers={"Content-Length":str(size if size is not None else len(raw))},
                               rfile=io.BytesIO(raw),connection=Mock(),_send_json=Mock(),
                               _run_bot_coroutine=lambda coroutine,**kw: asyncio.run(coroutine))
    def test_real_http_adapter(self):
        import json
        shop,order,tx=new_shop()
        url=b.prepare(shop,order,tx,["client@example.com"])[0]
        h=self.make_handler(json.dumps(payload()).encode())
        b.receive_http(h,shop,b.PATH_PREFIX+url.rsplit("/",1)[1])
        h._send_json.assert_called_once_with(200,{"success":True})
    def test_body_limit(self):
        h=self.make_handler(b"{}",b.MAX_BODY+1)
        b.receive_http(h,None,b.PATH_PREFIX+"A"*43)
        h._send_json.assert_called_once_with(413,{"success":False})
        self.assertEqual(h.rfile.tell(),0)
    def test_invalid_json(self):
        h=self.make_handler(b"bad json")
        b.receive_http(h,None,b.PATH_PREFIX+"A"*43)
        h._send_json.assert_called_once_with(400,{"success":False})
    def test_invalid_path(self):
        h=self.make_handler(b"{}")
        b.receive_http(h,None,b.PATH_PREFIX+"bad-token")
        h._send_json.assert_called_once_with(404,{"success":False})


class ProductionHookTests(unittest.TestCase):
    """Execute the exact edited production purchase function, with network stubbed."""
    def setUp(self):
        source=Path(__file__).with_name("bot.py").read_text()
        self.ast=ast.parse(source)
        node=next(n for n in self.ast.body if isinstance(n,ast.FunctionDef) and n.name=="purchase_buyer_api_product")
        class RequestException(Exception):pass
        self.requests=SimpleNamespace(post=Mock(),RequestException=RequestException,
            ConnectTimeout=type("ConnectTimeout",(RequestException,),{}),Timeout=type("Timeout",(RequestException,),{}),
            ConnectionError=type("ConnectionError",(RequestException,),{}))
        def nested(p,*paths):
            for path in paths:
                value=p
                for k in path.split("."):
                    value=value.get(k) if isinstance(value,dict) else None
                if value is not None:return value
        namespace=dict(requests=self.requests,re=re,BuyerAPIError=BuyerAPIError,business_slot_delivery=b,
            _validate_buyer_api_config=lambda p:{"type":"telegram_buyer","api_key":"FAKE"},
            is_seller_one_business_purchase_id=lambda p:p=="business",
            is_current_seller_one_business_supplier_id=lambda p:p=="new-slot-19801",
            SELLER_ONE_BUSINESS_API_ID="business",
            buyer_api_endpoint=lambda p,provider:"https://supplier.example"+p,
            seller_api_purchase_path=lambda p:"/purchase",
            _buyer_api_purchase_failure_metadata=lambda p,category="unknown":(category,b.order_reference(p)),
            _buyer_api_data=lambda p:p.get("data",p),_seller_api_nested_value=nested,
            _buyer_api_numeric_value=lambda v:v)
        exec(compile(ast.Module(body=[node],type_ignores=[]),"bot.py","exec"),namespace)
        self.purchase=namespace["purchase_buyer_api_product"]
    def response(self,p,code=200):
        self.requests.post.return_value=SimpleNamespace(ok=code<400,status_code=code,json=lambda:p)
    def test_actual_request_has_documented_callback(self):
        self.response({"success":True,"orderCode":"API_ORDER_42"})
        result=self.purchase("business",1,"client@example.com","default",webhook_url="https://shop.example/webhook")
        self.assertEqual(result["activation_status"],"pending_approval")
        self.assertEqual(self.requests.post.call_args.kwargs["json"]["webhook_url"],"https://shop.example/webhook")
        self.assertFalse(self.requests.post.call_args.kwargs["allow_redirects"])
    def test_actual_new_business_slot_id_is_not_remapped(self):
        self.response({"success":True,"orderCode":19801,"status":"processing","accounts":[]})
        result=self.purchase("new-slot-19801",1,"client@example.com","default",
                             webhook_url="https://shop.example/webhook")
        self.assertEqual(result,{"order_code":"19801","activation_status":"pending_approval"})
        self.assertEqual(self.requests.post.call_args.kwargs["json"]["product_id"],"new-slot-19801")
        self.assertEqual(self.requests.post.call_count,1)

    def test_new_slot_id_other_provider_rejected(self):
        with self.assertRaises(BuyerAPIError):
            self.purchase("new-slot-19801",1,"client@example.com","other",
                          webhook_url="https://shop.example/webhook")
        self.requests.post.assert_not_called()

    def test_actual_error_reference_saved(self):
        self.response({"success":False,"orderCode":"API_ORDER_42"},500)
        with self.assertRaises(BuyerAPIError) as exc:
            self.purchase("business",1,"client@example.com","default",webhook_url="https://shop.example/webhook")
        self.assertEqual(exc.exception.order_code,"API_ORDER_42")
    def test_regular_product_unchanged(self):
        self.response({"success":True,"orderCode":"A","accounts":["fake|fake"]})
        result=self.purchase("regular",1)
        self.assertEqual(result["accounts"],["fake|fake"])
        self.assertNotIn("webhook_url",self.requests.post.call_args.kwargs["json"])
    def test_webhook_cannot_be_used_for_unrelated_product(self):
        with self.assertRaises(BuyerAPIError):
            self.purchase("regular",1,webhook_url="https://shop.example/webhook")
        self.requests.post.assert_not_called()
    def test_both_customer_paths_call_checkout(self):
        nodes={n.name:ast.unparse(n) for n in self.ast.body if isinstance(n,ast.AsyncFunctionDef)}
        self.assertIn("business_slot_delivery.checkout",nodes["confirm_admin_business_invite"])
        self.assertIn("business_slot_delivery.checkout",nodes["process_api_shop_purchase"])
        self.assertIn('provider_id == \'default\'',nodes["process_api_shop_purchase"])


class LegacyRecoveryTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.shop,self.order,self.tx=new_shop()
        self.order.update(failure_category="empty_delivery",delivery_review_required=True,
                          activation_emails=["client@example.com"],seller_order_codes=["19801"],
                          activation_results=[{"email":"client@example.com","status":"pending_support",
                                               "seller_order_code":"19801","delivered_count":0}])
        self.tx.update(status="Completed")
        self.tx["meta"]["fulfillment_status"]="pending_support"
        self.shop.api_product_mappings={"business":{"api_product_id":"business","provider_id":"default",
                                                     "name":"SLOT CHAT GPT BUSINESS","is_slot_product":True}}
        self.shop.api_purchase_in_progress=set()
        self.shop.is_admin=lambda uid: uid==101
        self.shop.purchase_buyer_api_product=Mock(side_effect=AssertionError("must not purchase"))

    async def test_verified_old_order_no_charge_and_one_notice(self):
        pairs=b.legacy_recovery_attempts(self.shop,self.order)
        self.assertEqual(pairs,[{"email":"client@example.com","order_code":"19801","status":"invite_sent"}])
        self.assertTrue(b.recover_verified_legacy(self.shop,self.order,101,pairs))
        self.assertEqual(self.order["status"],"Invite Sent")
        self.assertEqual(self.tx["meta"]["fulfillment_status"],"completed")
        self.assertEqual(self.order["business_slot_manually_verified_by"],101)
        self.assertEqual(self.shop.user_wallet,{99:10.0})
        self.shop.purchase_buyer_api_product.assert_not_called()
        self.assertFalse(b.recover_verified_legacy(self.shop,self.order,101,pairs))
        bot=SimpleNamespace(send_message=AsyncMock())
        await b.send_completion(self.shop,bot,self.order)
        await b.send_completion(self.shop,bot,self.order)
        bot.send_message.assert_awaited_once()
        self.assertIn("Order Completed!",bot.send_message.call_args.args[1])

    async def test_unmatched_wrong_ref_or_refund_never_recover(self):
        pairs=b.legacy_recovery_attempts(self.shop,self.order)
        self.assertFalse(b.recover_verified_legacy(self.shop,self.order,99,pairs))
        self.assertFalse(b.recover_verified_legacy(self.shop,self.order,101,[{**pairs[0],"order_code":"DIFFERENT"}]))
        for fields in (
            {"provider_id":"seller2"},{"failure_category":"timeout"},{"delivered_items":["x"]},
            {"admin_resolution":{"kind":"refund"}},{"seller_order_codes":["different"]},
            {"activation_results":[]},{"activation_emails":["someone_else@example.com"]},
            {"refunded_amount":6},
        ):
            with self.subTest(fields=fields):
                copy_order={**self.order,**fields}
                self.assertFalse(b.legacy_recovery_attempts(self.shop,copy_order))
        self.assertEqual(self.order["status"],"pending_support")
        self.assertEqual(self.shop.user_wallet,{99:10.0})

    async def test_old_gemini_can_only_recover_after_reference_verification(self):
        self.order.update(api_product_id="gemini",product="Gemini Family Slot",
                          seller_order_codes=["19892"],
                          activation_results=[{"email":"client@example.com","status":"pending_support",
                                               "seller_order_code":"19892","delivered_count":0}])
        self.shop.api_product_mappings={"gemini":{"api_product_id":"gemini","provider_id":"default",
                                                    "name":"Gemini Family Slot","is_slot_product":True}}
        pairs=b.legacy_recovery_attempts(self.shop,self.order)
        self.assertEqual(pairs,[{"email":"client@example.com","order_code":"19892","status":"invite_sent"}])
        self.assertFalse(b.recover_verified_legacy(self.shop,self.order,99,pairs))
        self.assertFalse(b.recover_verified_legacy(self.shop,self.order,101,[{**pairs[0],"order_code":"wrong"}]))
        self.assertTrue(b.recover_verified_legacy(self.shop,self.order,101,pairs))
        self.assertFalse(b.recover_verified_legacy(self.shop,self.order,101,pairs))
        bot=SimpleNamespace(send_message=AsyncMock())
        await b.send_completion(self.shop,bot,self.order)
        self.assertIn("Gemini Family Slot",bot.send_message.call_args.args[1])
        self.assertEqual(self.order["status"],"Invite Sent")
        self.shop.purchase_buyer_api_product.assert_not_called()

    async def test_legacy_recovery_persistence_failure_rolls_back(self):
        pairs=b.legacy_recovery_attempts(self.shop,self.order)
        before=copy.deepcopy(self.order)
        tx=copy.deepcopy(self.tx)
        self.shop.save_bot_state_strict.side_effect=RuntimeError()
        with self.assertRaises(RuntimeError):
            b.recover_verified_legacy(self.shop,self.order,101,pairs)
        self.assertEqual(self.order,before)
        self.assertEqual(self.tx,tx)


class ActualCheckoutRoutingTests(unittest.IsolatedAsyncioTestCase):
    """Execute production mapping recognizer and real customer checkout routing.
    The provider, wallet reservation, Telegram and persistence are isolated.
    """
    async def asyncSetUp(self):
        import sys
        import os
        import secrets
        from decimal import Decimal
        source = Path(__file__).with_name("bot.py").read_text()
        tree = ast.parse(source)
        self.shop, self.order, self.tx = new_shop()
        self.mapping = {"api_product_id":"w2_new_business_19801", "provider_id":"default",
                        "name":"SLOT CHAT GPT BUSINESS ( BH24H )", "custom_name":"Slot ChatGPT Business",
                        "requires_customer_email":True, "is_slot_product":True, "selling_price":6}
        self.provider = {"enabled":True,"configured":True,"type":"telegram_buyer"}
        self.context = SimpleNamespace(bot=SimpleNamespace(send_message=AsyncMock()))
        self.check = AsyncMock(return_value=True)
        self.facade = SimpleNamespace(checkout=self.check, valid_reference=b.valid_reference,
                                      is_supplier_business_slot=b.is_supplier_business_slot,
                                      is_supplier_invitation_slot=b.is_supplier_invitation_slot)
        self.reservation = Mock(return_value=(self.order,self.tx))
        self.ns = dict(sys=sys, os=os, re=re, Decimal=Decimal, secrets=secrets, asyncio=asyncio,
                       ContextTypes=SimpleNamespace(DEFAULT_TYPE=object), BuyerAPIError=BuyerAPIError,
                       SELLER_ONE_BUSINESS_API_ID="w1_legacy", SELLER_ONE_BUSINESS_LEGACY_API_ID="legacy",
                       SELLER_ONE_BUSINESS_SLOT_ID="manual", api_product_mappings={self.mapping["api_product_id"]:self.mapping},
                       business_slot_delivery=self.facade, dantehub_api=SimpleNamespace(PROVIDER_TYPE="dantehub_v1"),
                       find_api_shop_mapping=lambda _:self.mapping, is_jero_mapping=lambda _:False,
                       get_seller_api_provider=lambda _:self.provider, validate_api_shop_purchase=lambda *a:None,
                       api_mapping_requires_customer_email=lambda m:m.get("requires_customer_email",False),
                       api_shop_mapping_price=lambda m:m["selling_price"], wallet_usd=lambda v:Decimal(str(v)),
                       wallet_balance_usd=lambda uid:Decimal("20"), is_valid_customer_email=lambda e:"@" in e,
                       api_purchase_in_progress=set(), reserve_mapped_wallet_purchase=self.reservation,
                       t=lambda *a:str(a[-1]))
        names = {"seller_one_business_remap_id","is_seller_one_business_purchase_id","seller_one_business_checkout_id",
                 "is_current_seller_one_business_supplier_id","business_invite_uses_seller_api",
                 "is_admin_business_invite","mapping_provider_id","seller_api_mapping_key","process_api_shop_purchase"}
        nodes = [n for n in tree.body if isinstance(n,(ast.FunctionDef,ast.AsyncFunctionDef)) and n.name in names]
        exec(compile(ast.Module(body=nodes,type_ignores=[]),"bot.py","exec"),self.ns)

    async def test_actual_customer_checkout_new_supplier_id_uses_webhook_flow(self):
        self.assertEqual(self.ns["seller_one_business_checkout_id"](self.mapping),self.mapping["api_product_id"])
        self.assertTrue(self.ns["is_current_seller_one_business_supplier_id"](self.mapping["api_product_id"]))
        self.assertTrue(await self.ns["process_api_shop_purchase"](self.context,99,"token",1,["client@example.com"],
                                                                 request_key="one"))
        self.reservation.assert_called_once()
        self.check.assert_awaited_once()
        self.assertEqual(self.check.call_args.args[2],self.mapping)
        self.assertEqual(self.check.call_args.args[5],["client@example.com"])
        self.assertEqual(self.ns["api_purchase_in_progress"],set())

    async def test_actual_customer_checkout_all_invite_slot_skus(self):
        for name,flags in (
            ("Slot Gemini AI Pro 5TB 6 Months (24H Warranty)",{"is_slot_product":True}),
            ("Gemini AI Family",{"isSlotProduct":True}),
            ("Other Slot",{"requires_customer_email":True}),
            ("Brand New Product",{"is_slot_product":True}),
        ):
            with self.subTest(name=name):
                self.mapping.clear()
                self.mapping.update(api_product_id="new_unique_id",provider_id="default",name=name,
                                    selling_price=4.5,requires_customer_email=True,**{k:v for k,v in flags.items()
                                                                              if k!="requires_customer_email"})
                self.ns["api_product_mappings"]={"new_unique_id":self.mapping}
                self.check.reset_mock()
                self.assertTrue(self.ns["is_current_seller_one_business_supplier_id"]("new_unique_id"))
                self.assertTrue(await self.ns["process_api_shop_purchase"](self.context,99,"token",1,
                                                                       ["client@example.com"],request_key="one"))
                self.check.assert_awaited_once()
                self.assertEqual(self.check.call_args.args[2],self.mapping)
                self.assertEqual(self.ns["api_purchase_in_progress"],set())

    async def test_mapping_flags_and_provider_isolate_regular_products(self):
        identify=self.ns["seller_one_business_checkout_id"]
        self.assertIsNone(identify({**self.mapping,"provider_id":"seller2"}))
        self.assertEqual(identify({**self.mapping,"name":"Spotify Slot","custom_name":"ChatGPT Business Slot"}),
                         self.mapping["api_product_id"])
        self.assertEqual(identify({**self.mapping,"name":"ChatGPT Plus Slot"}),self.mapping["api_product_id"])
        self.assertIsNone(identify({**self.mapping,"name":"Spotify Account","is_slot_product":False}))
        self.assertIsNone(identify({**self.mapping,"name":"Spotify Account","is_slot_product":False,
                                    "custom_name":"Slot ChatGPT Business"}))
        self.assertIsNone(identify({**self.mapping,"is_slot_product":False,"requires_customer_email":False}))
        self.assertEqual(identify({"provider_id":"default","api_product_id":"legacy"}),"w1_legacy")
        with patch.dict("os.environ",{"SELLER_ONE_BUSINESS_API_ENABLED":"1"}):
            self.assertEqual(identify({"provider_id":"default","api_product_id":"manual",
                                       "business_invite_capacity":"unlimited"}),"w1_legacy")
        self.assertFalse(self.ns["is_current_seller_one_business_supplier_id"]("not-mapped"))


if __name__ == "__main__":
    unittest.main()

