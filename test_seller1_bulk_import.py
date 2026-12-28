"""Offline integration tests against real bot catalog helpers and folder overlay."""
import ast
import asyncio
import copy
import os
import sys
import threading
import types
import unittest
from datetime import datetime
from decimal import Decimal, ROUND_HALF_UP, InvalidOperation
from pathlib import Path
from unittest.mock import AsyncMock, Mock
from types import SimpleNamespace

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent / "base"))
try:
    import telegram
except ImportError:
    telegram = types.ModuleType("telegram")
    telegram.InlineKeyboardButton = lambda *a, **kw: SimpleNamespace(text=a[0], **kw)
    telegram.InlineKeyboardMarkup = lambda rows: SimpleNamespace(inline_keyboard=rows)
    err = types.ModuleType("telegram.error")
    err.TelegramError = Exception
    sys.modules.update({"telegram": telegram, "telegram.error": err})

import folder_management as fm
import seller1_bulk_import as bulk

NAMES = set("""
mapping_provider_id seller_api_mapping_key api_product_order_identity api_product_shop_order_item
api_product_mapping_by_id canonical_shop_order_item configured_shop_order_items _configured_shop_order_items_unlocked
saved_api_shop_mappings sync_api_product_shop_order _first_buyer_api_product_value extract_buyer_api_product_fields
_buyer_api_numeric_value _buyer_api_bool_value _buyer_api_product_id _api_product_mapping_snapshot
_update_api_product_mapping_unlocked api_mapping_pricing_mode recalculate_api_mapping_selling_price
api_shop_mapping_enable_errors is_api_shop_mapping_visible store_position_record safe_decimal
_jero_mapping_snapshot_fields
""".split())
BOT_TREE = ast.parse((HERE / "bot.py").read_text())
CODE = compile(ast.Module(body=[n for n in BOT_TREE.body if isinstance(n, ast.FunctionDef) and n.name in NAMES], type_ignores=[]), str(HERE / "bot.py"), "exec")

def product(pid, cost=2, stock=4, name="MiniMax Redeem 200K Credits", desc="Redeem credits at VIBI.PRO. Each code can only be used once.", **extra):
    return dict(id=pid, name=name, price=cost, stock=stock, description=desc, **extra)

def fixture():
    shop = types.ModuleType("fixture_shop")
    shop.__dict__.update(dict(
        datetime=datetime, Decimal=Decimal, ROUND_HALF_UP=ROUND_HALF_UP, InvalidOperation=InvalidOperation,
        os=os, shop_order_lock=threading.RLock(), topup_credit_lock=threading.RLock(),
        dantehub_api=SimpleNamespace(mapping_snapshot=lambda p: {}),
        api_mapping_display_name=lambda m: m.get("custom_name") or m["name"],
        _category_normal_icon_text=lambda c: c.get("icon", "📁"),
        _category_custom_emoji_id=lambda c: c.get("icon_custom_emoji_id", ""),
        is_seller_one_business_activation=lambda m: False,
        is_admin_business_invite=lambda m: False,
        seller_one_business_remap_id=lambda: "",
        is_manual_delivery_product=lambda m: False, _storefront_local_visible=lambda m: m.get("enabled", True),
        DEFAULT_CATEGORY_ID="root", CATEGORIES={"root":{"name":"Root"}, "chat":{"name":"ChatGPT", "icon":"🤖"}},
        PRODUCTS={"local":{"name":"Local product", "category_id":"chat", "enabled":True, "accounts":["private"]}},
        product_order=["local"], category_order=["root", "chat"],
        api_product_mappings={
            "old":{"api_product_id":"old","name":"MiniMax Redeem 100K Credits","custom_name":"MiniMax 100K Credits • GenVoice","enabled":True,"pricing_mode":"fixed_profit","fixed_profit":.5,"selling_price":2.5,"category_id":"root","icon":"🎙️","icon_custom_emoji_id":"123456"},
            "disabled":{"api_product_id":"disabled","name":"Disabled original","enabled":False,"category_id":"root","selling_price":1},
            "p2:other":{"api_product_id":"other","provider_id":"p2","name":"Other provider","enabled":True,"category_id":"chat","selling_price":2}},
        shop_order=["category:chat", "product:local", "api_product:old", "api_product:disabled", "api_product:p2|other"],
        folder_design_draft={}, folder_design_live={},
        save_bot_state_strict=Mock(), private_customer_admin=lambda u: u.admin,
        user_mode={7:"admin"}, selected_seller_api_provider_id=lambda uid: "default",
        admin_temp={}, fetch_buyer_api_products=Mock(),
        orders={"o":{"status":"Completed"}}, balances={7:10},
    ))
    exec(CODE, shop.__dict__)
    d = fm._new_draft(fm.live_layout(shop))
    d["folders"]["mini"] = {"name":"MiniMax","icon":"🎙️","visible":True,"icon_custom_emoji_id":"123456"}
    d["folder_order"].append("mini")
    d["lists"]["root"].remove("api_product:old")
    d["lists"]["mini"] = ["api_product:old"]
    shop.folder_design_draft.update(copy.deepcopy(d))
    shop.folder_design_live.update({"schema":fm.SCHEMA,"release_id":"live-original","layout":copy.deepcopy(d)})
    return shop

def snapshot(s):
    return copy.deepcopy([s.api_product_mappings,s.shop_order,s.folder_design_draft,s.folder_design_live,s.PRODUCTS,s.orders,s.balances,s.CATEGORIES])

class TestBulk(unittest.TestCase):
    def setUp(self): self.s=fixture()
    def plan(self, p): return bulk.make_plan(self.s,p,len(p))
    def test_actual_mapping_and_folder_integration(self):
        s=self.s; old=snapshot(s)
        items=[product("new",2,0),product("new2",3,3,"ElevenLabs Redeem 300K Credits"),
               product("old"),product("disabled"),product("bad",name="Aged GitHub accounts"),
               product("expensive",11,name="MiniMax Redeem 999K Credits")]
        p=self.plan(items)
        self.assertEqual(snapshot(s),old)
        self.assertEqual(len(p["candidates"]),2)
        self.assertEqual(bulk.apply_plan(s,p,p["digest"]),2)
        self.assertEqual({k:s.api_product_mappings[k] for k in old[0]},old[0])
        self.assertEqual(s.shop_order[:len(old[1])],old[1])
        self.assertEqual(snapshot(s)[4:],old[4:])
        self.assertEqual(s.api_product_mappings["new"]["selling_price"],2.5)
        self.assertEqual(s.api_product_mappings["new"]["last_stock"],0)
        self.assertEqual(s.api_product_mappings["new2"]["selling_price"],4)
        self.assertEqual(s.api_product_mappings["new"]["details_rich"]["entities"][0]["custom_emoji_id"],"123456")
        a=fm.active_layout(s)
        self.assertEqual(a["folder_order"][:2],["chat","mini"])
        self.assertEqual(a["lists"]["mini"],["api_product:old","api_product:new"])
        self.assertEqual(a["lists"]["root"],["api_product:disabled"])
        self.assertEqual(a["lists"][a["folder_order"][-1]],["api_product:new2"])
        fm._validate_release(s,a)
        s.save_bot_state_strict.assert_called_once()
        self.assertEqual(len(self.plan(items)["candidates"]),0)
    def test_rollback(self):
        s=self.s; before=snapshot(s); p=self.plan([product("new")])
        s.save_bot_state_strict.side_effect=RuntimeError("db failed")
        with self.assertRaises(RuntimeError): bulk.apply_plan(s,p,p["digest"])
        self.assertEqual(snapshot(s),before)
    def test_price_change(self):
        p=self.plan([product("new",2)]); q=self.plan([product("new",3)])
        with self.assertRaises(bulk.ImportError): bulk.apply_plan(self.s,q,p["digest"])
        self.s.save_bot_state_strict.assert_not_called()
    def test_stock_change(self):
        p=self.plan([product("new",2,1)]); q=self.plan([product("new",2,0)])
        self.assertEqual(p["digest"],q["digest"])
        self.assertEqual(bulk.apply_plan(self.s,q,p["digest"]),1)
    def test_draft_change(self):
        self.s.folder_design_draft["folder_order"].reverse()
        with self.assertRaises(bulk.ImportError): self.plan([product("new")])
    def test_stale_release(self):
        p=self.plan([product("new")]); self.s.folder_design_live["release_id"]="else"
        with self.assertRaises(bulk.ImportError): bulk.apply_plan(self.s,p,p["digest"])
    def test_missing_catalog(self):
        with self.assertRaises(bulk.ImportError): bulk.make_plan(self.s,[product("x")],2)
    def test_malformed_duplicate_and_review(self):
        p=self.plan([product("x"),product("x"),product("y",stock=-1),product("z",requiresCustomerEmail=True),
            product("a",name="MiniMax Redeem 40K Credits",desc="unknown platform"),
            product("b",name="MiniMax Redeem 40K Credits",desc="VIBI.PRO password"),
            product("c",cost=11),product("d",name="MiniMax Redeem 100K Credits"),
            product("e",name="Unknown product"),None])
        self.assertEqual(len(p["candidates"]),0)
    def test_large_catalog(self):
        p=self.plan([product(f"x{i}",name=f"MiniMax Redeem {1000+i}K Credits") for i in range(513)])
        self.assertEqual(len(p["candidates"]),513)
        self.assertEqual(bulk.apply_plan(self.s,p,p["digest"]),513)
        fm._validate_release(self.s,fm.active_layout(self.s))
    def test_margin(self):
        for c,m in [(1,.5),(2,.5),(2.01,.75),(2.99,.75),(3,1),(10,1)]:
            self.assertEqual(float(bulk._margin(Decimal(str(c)))),m)
    def test_audit(self):
        raw=product("x",name="=1+1")
        self.assertIn("'=1+1",bulk._audit_csv(self.plan([raw])).getvalue().decode("utf-8-sig"))
    def test_private_auth_and_confirm_replay(self):
        s=self.s
        def update(data,admin=True):
            return SimpleNamespace(admin=admin,effective_user=SimpleNamespace(id=7),callback_query=SimpleNamespace(data=data,answer=AsyncMock(),message=SimpleNamespace(reply_text=AsyncMock(),reply_document=AsyncMock())))
        s.fetch_buyer_api_products.return_value=([product("new")],1)
        asyncio.run(bulk.callback(s,update("s1bulk:preview",False),None))
        s.fetch_buyer_api_products.assert_not_called()
        asyncio.run(bulk.callback(s,update("s1bulk:preview"),None))
        nonce=s.admin_temp[7]["seller1_bulk"]["nonce"]
        self.assertNotIn("new",s.api_product_mappings)
        asyncio.run(bulk.callback(s,update("s1bulk:confirm:"+nonce),None))
        self.assertIn("new",s.api_product_mappings)
        asyncio.run(bulk.callback(s,update("s1bulk:confirm:"+nonce),None))
        s.save_bot_state_strict.assert_called_once()

if __name__=="__main__": unittest.main()
