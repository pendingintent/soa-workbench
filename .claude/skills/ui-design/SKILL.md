---
name: ui-design
description: Apply the soa-workbench design system to new or updated HTML templates. Use when asked to build, update, or style any UI page or partial in this project.
---

All HTML templates in this project must use CSS classes from
`src/soa_builder/web/static/style.css`. The preferred layout pattern for any
embedded edit or metadata section is the **study-meta-card** style confirmed by
the user in May 2026.

---

## Preferred pattern: study-meta-card

Use this as the default for any new embedded edit/metadata section on the edit
page or similar forms:

```html
<div class="study-meta-card">
  <h3>Section Title</h3>
  <form method="post" action="..." class="am-grid-2">
    <div class="am-field">
      <label class="am-field-label">Field <span class="am-required">*</span></label>
      <input class="am-input" />
    </div>
    <div class="am-field am-field-span">
      <label class="am-field-label">Description</label>
      <textarea class="am-textarea" rows="3"></textarea>
    </div>
    <div class="am-field-span am-flex-center-row" style="gap:8px;">
      <button type="submit" class="am-btn am-btn-info">Save</button>
    </div>
  </form>
</div>
```

- `am-grid-2` — 2-column responsive form grid inside the card
- `am-field` — wraps label + control
- `am-field-span` — full-width field (spans both columns)
- Sub-section divider inside a card: `<hr class="am-hr-divider">`

---

## Navigation / page structure

```html
<div class="am-mb-12">
  <a href="..." class="am-back-link">&larr; Return to ...</a>
</div>
<hr class="fz-section-divider" />
```

## Section headings

```html
<h3 class="fz-section-heading">Title</h3>
<h3 class="fz-section-heading-danger">Warning Title</h3>
<h2 class="am-page-title">Page Title</h2>
```

## Tables

```html
<table class="fz-table">
  <tr class="fz-thead-row">
    <th>Column</th>
  </tr>
  {% for item in items %}
  <tr>
    <td class="fz-td-version">{{ item.name }}</td>
    <td class="fz-td-date">{{ item.date }}</td>
    <td class="am-td-center">...</td>
  </tr>
  {% else %}
  <tr class="fz-empty-row"><td colspan="N">Nothing yet.</td></tr>
  {% endfor %}
</table>
```

- Inline edit inputs in cells: `am-input-compact` / `am-select-compact`
- UID chips: `<span class="obj-uid">{{ uid }}</span>`

## Buttons

```html
<button class="am-btn am-btn-info">Create</button>       <!-- purple, create -->
<button class="am-btn am-btn-slate">View</button>         <!-- grey, secondary -->
<button class="am-btn am-btn-primary">Save</button>       <!-- blue, primary -->
<button class="am-btn am-btn-success">Compare</button>    <!-- green -->
<button class="am-btn am-btn-danger">Delete</button>      <!-- red, destructive -->
<!-- sizes: am-btn-sm  am-btn-xs -->
```

## HTMX delete pattern (in lists/tables)

```html
<form hx-post="/ui/soa/{{ soa_id }}/entity/{{ id }}/delete"
      hx-target="#section-container"
      hx-swap="outerHTML"
      style="display:inline;">
  <button type="submit" class="am-btn am-btn-danger am-btn-xs">&times;</button>
</form>
```

## Form controls (standalone)

```html
<div class="am-field">
  <label class="am-field-label">Field <span class="am-required">*</span></label>
  <input class="am-input" />
  <textarea class="am-textarea" rows="3"></textarea>
  <select class="am-select"></select>
</div>
```

## Create cards

```html
<div class="fz-create-card">
  <h3>Create X</h3>
  <form class="fz-form-row">
    <div class="am-field">...</div>
    <button type="submit" class="am-btn am-btn-info">Create X</button>
  </form>
</div>
```

## Colour palette (CSS variables — never hardcode hex)

Official CDISC brand palette (soa-workbench rebrand, see
`--cdisc-*` tokens in `style.css`'s `:root`). Semantic `--am-*`
names are aliases onto these — always reference the semantic name,
never `--cdisc-*` directly, in template/component CSS.

```
var(--am-primary)      #134678  primary/brand (CDISC Blue) — main action buttons, focus rings
var(--am-purple)       #553278  secondary header/accent (CDISC Purple) — page titles, panels, UID chips
var(--am-info)         #553278  create/informational (CDISC Purple) — deliberately shares hue with --am-purple, distinct from --am-primary
var(--am-danger)       #C94543  destructive (CDISC Red)
var(--am-success)      #286040  positive (CDISC Green)
var(--am-slate)        #455a64  neutral/secondary
var(--am-border)               subtle borders
var(--am-surface)      #f8fafc  light background
var(--am-text-mid)     #475569  secondary text
var(--am-text-muted)   #94a3b8  placeholder/empty state
```

## Rules

- No inline `style=""` except for dynamic show/hide (`display:none`) or
  layout values that have no CSS class equivalent (e.g. `gap`, `flex-wrap`).
- Never hardcode hex colours — always use CSS variables.
- Use `am-btn-xs` for × delete buttons inside tables/lists.
- Use `hx-post` (not `hx-delete`) for HTMX delete operations — matches
  the existing codebase convention.
