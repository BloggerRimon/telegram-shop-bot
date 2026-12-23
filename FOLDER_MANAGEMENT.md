# Folder Management (draft phase)

Open **Admin → Categories → Folder Management (Draft)**. The legacy category
actions remain available; they still edit the live catalog immediately.

- Create a folder with a name and normal emoji or Telegram custom emoji.
- Manage an existing folder: rename, change emoji, bulk add/remove local and
  mapped API products, hide/show, delete, reorder.
- Reorder folders by one exact position or move up/down. Grid order is
  left-to-right then top-to-bottom.
- Choose a folder's product list to reorder packages; move them to Uncategorized
  without deleting the product.
- Bulk selection supports search and multiple pages. Nothing is moved until
  Save Selected is pressed.
- Preview the draft grid and its package menus with current live prices/stock.
  Preview has no purchase, notify or checkout callbacks.
- Reset Draft copies the currently configured live layout; it does not delete
  live data.

Existing category IDs (including token folders), canonical local and API item
identities, and existing configured order are imported. Draft-only folders get
new stable IDs. Draft persistence is part of the bot state. Draft records hold
only layout metadata and product references, not products or credentials.
Catalog additions are projected into the draft without changing prior explicit
placements. A live-layout signature warns the admin if the live layout changes.
Draft deletion returns both kinds of products to Uncategorized in the draft.

**No publishing or customer-menu changes are implemented in this phase.** The
existing customer navigation, checkout, wallet, stock and fulfillment code are
not replaced. The next phase must implement an explicit validated publish flow
and handle changes to the live layout made since draft creation.

The legacy category count and delete actions also include mapped API products
now, preventing orphaned mappings after a legacy folder deletion.
