# Folder management and customer menu

Open **Admin → Categories → Folder Management (Draft)**. The legacy category
controls remain available and continue to edit the original catalog.

## Organize the draft

- Create a folder with a name and normal emoji or Telegram custom emoji.
- An existing live folder’s saved normal or custom/animated emoji can be applied separately via **Apply Emoji to Live**, then tap the preview button. The actual Telegram custom icon is previewed before confirmation; if rejected, no live change is made. Other draft edits remain unpublished. A new folder still requires Publish New Design.
- **Button Size** in Manage Folder lets the admin choose Auto, Small (up to three buttons per row), Medium (up to two), or Full Width (one). Long names are protected by the automatic fit limit. For existing published folders, selecting a size updates only that folder’s size in the live snapshot and draft immediately. New folders remain draft-only until publication. Existing folders default to Auto, retaining the previous row layout.
- Rename folders, edit the emoji, show/hide, delete, reorder, and bulk add or
  remove existing local and API products using search and multiple pages.
- Set a folder or package to an exact position or move it up/down. The grid
  follows the configured order left to right, then top to bottom.
- Removing products or deleting draft folders returns the item references to
  Unassigned, an admin-only list. It never deletes actual products.
- Preview the adaptive 1-, 2- or 3-column folder grid and full-width package rows with current
  prices, stock and availability. Preview has no purchase or notify callbacks.
- Reset Draft copies the currently published design, or the original layout
  when the new design is not active.

## Publish safely

A deployment of this code does **not** activate the new customer design. Old
state has no published layout, so the original customer menu stays active.
Existing draft state is loaded unchanged and reconciled with current product
identities. After reviewing the preview, choose **Publish New Design**, review
folder and product counts, then **Confirm Publish**. Every active local and mapped API product must belong to a named service folder before publishing. Paused and unlisted products move to the private Unassigned list in the draft, without deleting products or changing API mappings. Stock-out/Notify products remain active. The draft review counts active products separately; inactive unassigned products do not block publication. The unassigned list is never visible to customers. The private admin-only,
single-use confirmation is invalidated by a draft, catalog layout or product visibility change.
If the original catalog changed, the review explicitly warns that the draft
layout takes precedence for existing assignments. A failed save restores the
previous in-memory draft and active design and reports an error.

The published layout is a separate durable snapshot of folder metadata and
canonical item references. It never writes prices, stock, credentials, order,
wallet, payment, product IDs, or legacy placement fields. Subsequent draft
edits are isolated until the admin publishes again. **Restore Original Design**
with confirmation switches back to the legacy menu and preserves the draft.

## Customer browsing

The root uses one, two or three folder buttons per row depending on the display width of adjacent folder names, preserving order and using the full configured names. Long folder names receive a full-width row, up to 24 folders per page. There is
no Uncategorized or Unassigned customer folder, even if new products are added
after publication. Packages
use full-width rows, 15 per page, from the original local/API catalog. Existing
product detail, notification, checkout and supplier callback identifiers are
reused; prices, stock, promotions and VIP pricing are read dynamically. A return
from package details remembers the browsing folder/page. Existing navigation
and dashboard paths continue to work; stale/hidden folder links go to the root.
Styled buttons use Telegram's supported custom emoji and styles; plain buttons
are retried if rejected. The visible-folder order and membership are identical
in preview and the published design, subject to customer-specific pricing and
current availability.

Empty folders and folders with no active packages are omitted from browsing and preview. Hidden folders are excluded from browsing; this is not a product disable or
revocation of old purchase links. The original availability controls still
apply to product callbacks. New catalog records are included using their
legacy category if already present in the published design. Records without a
published folder remain admin-only until assigned and published. New legacy
folders are not automatically published; removed catalog records disappear. Existing published assignments are not overridden
by legacy category movement or renaming. Use Folder Management for design
changes and publish again. The original layout remains available for rollback.

The legacy category count/delete fix from the draft phase is unchanged.
