"""Styles and keyboard and pointer interactions for the route map."""

MAP_CSS = """
#routes { display:flow-root; position:relative; }
.map-heading { display:flex; align-items:baseline; justify-content:space-between; gap:.75rem; margin:.95rem 0 .55rem; }
.map-heading h2 { margin:0; font-size:1.22rem; }
.map-heading > span,.map-filter,.map-note { color:var(--sub); font-size:.8rem; }
.map-filter { display:flex; flex-wrap:wrap; align-items:center; justify-content:flex-end; gap:.35rem .7rem; }
.map-filter input { width:min(12rem,38vw); }
.map-no-routes { padding:.8rem; }
.map-shell { background:#fff; border:1px solid #cbdcd5; border-radius:12px; }
.map-scroll { overflow:auto; max-height:clamp(285px,47vh,475px); scrollbar-gutter:stable; border-radius:12px 12px 0 0; }
.map-grid { position:relative; min-width:max(680px,calc(var(--lanes) * 226px)); isolation:isolate; }
.map-hosts,.map-row { display:grid; grid-template-columns:repeat(calc(var(--lanes) * 2),minmax(0,1fr)); }
.map-hosts { position:sticky; top:0; z-index:2; background:#f5f8f6; box-shadow:0 1px #cbdcd5; }
.map-host { grid-column:span 2; display:flex; align-items:center; gap:.55rem; padding:.65rem .95rem;
 border-inline-end:1px solid #e0e9e4; font-size:.82rem; font-weight:720; color:#30504d; }
.map-host .map-icon { background:#e6ecef; color:#315467; width:26px; height:26px; padding:5px; border-radius:7px; }
.map-host.lane-1 .map-icon { background:#ddefe8; color:#106450; }
.map-host.lane-2 .map-icon { background:#ece6f6; color:#695489; }
.map-host.lane-3 .map-icon { background:#e4ecfa; color:#315889; }
.map-host.lane-4 .map-icon { background:#f8ebdc; color:#825a30; }
.map-icon { display:block; flex:none; width:16px; height:16px; }
.map-row { position:relative; min-height:76px; padding:.45rem 0 .35rem; border-bottom:1px solid #e2ece7;
 background:repeating-linear-gradient(to right,transparent 0 calc(100% / var(--lanes) - 1px),
 #e6ede8 calc(100% / var(--lanes) - 1px) calc(100% / var(--lanes))); }
.map-row.transferring { background-color:#f0f8f4; }
.map-row:last-child { border-bottom:none; }
.map-select { position:relative; min-width:0; color:var(--ink); background:#fff; border:1px solid #cbdcd6;
 font-size:.78rem; padding:.27rem .42rem; display:flex; align-items:center; gap:.35rem; text-align:left; }
.map-select > span:not(.scan-dot,.map-meter) { overflow:hidden; white-space:nowrap; text-overflow:ellipsis; }
.map-select:hover,.map-select[aria-expanded="true"] { background:#e8f4ed; border-color:#397f6c; }
.map-node { grid-row:1; align-self:start; justify-self:center; min-height:28px; max-width:calc(100% - 18px);
 z-index:1; font-weight:650; }
.map-node .map-icon { color:#476d66; }
.map-node > span:first-of-type { direction:rtl; text-align:left; unicode-bidi:plaintext; }
.scan-dot { width:8px; height:8px; border:1.45px solid #ae771e; border-radius:50%; flex:none; }
.scan-dot.scanning { background:#b47b24; }
.map-edge { --route-color:#6a847c; position:absolute; top:36px; left:var(--left); width:var(--width); height:6px;
 border-inline:1px solid var(--route-color); border-bottom:1px solid var(--route-color); pointer-events:none; }
.map-edge::after { content:""; position:absolute; right:7px; bottom:-5px; width:9px; height:9px;
 border-top:2px solid var(--route-color); border-right:2px solid var(--route-color); transform:rotate(45deg); }
.map-edge.reversed::after { right:auto; left:7px; transform:rotate(-135deg); }
.transferring .map-edge { --route-color:#168064; border-bottom-width:3px; }
.transferring .map-edge::after { bottom:-6px; border-width:3px; }
.scanning .map-edge { border-bottom:2px dashed var(--route-color); }
.held .map-edge { --route-color:#b49a77; border-bottom-style:dotted; }
.map-route-strip { grid-column:1/-1; grid-row:2; display:flex; gap:.4rem; align-items:center; flex-wrap:wrap;
 justify-content:center; margin:.55rem .4rem 0; }
.map-route-button { background:#f0f5f1; border-color:transparent; color:#45625b; font-size:.72rem; max-width:22rem; }
.map-run { display:flex; align-items:center; gap:.27rem; min-width:0; }
.map-run-button { max-width:17rem; color:#145e4c; border-color:#b2d4c6; font-weight:700; }
.map-run-button .map-icon { fill:#dcefe6; }
.map-meter { background:conic-gradient(#087759 var(--done),#dbeae2 0); border-radius:50%;
 width:14px; aspect-ratio:1; flex:none; display:grid; place-items:center; }
.map-meter::before { content:""; background:white; border-radius:50%; width:8px; aspect-ratio:1; }
.map-tag { display:inline-block; background:#e9f3ef; border:1px solid #cfdfd9; color:#24594c; border-radius:4px;
 padding:.04rem .36rem; font-weight:650; font-size:.71rem; margin-inline-end:.25rem; overflow-wrap:anywhere; }
.map-key { display:flex; flex-wrap:wrap; gap:.85rem; padding:.55rem .8rem; color:var(--sub); font-size:.74rem;
 border-top:1px solid #e0e9e4; }
.map-key span { display:flex; align-items:center; gap:.35rem; }
.map-swatch { width:17px; border-bottom:1px solid #6a847c; }
.swatch-active { border-bottom:3px solid #168064; } .swatch-held { border-bottom:1px dotted #a47842; }
.map-tooltip,#map-inspector { background:#fff; border:1px solid #b9cec6; color:var(--ink); padding:.75rem .9rem;
 border-radius:8px; box-shadow:0 6px 21px #213a3023; }
.map-tooltip { position:fixed; z-index:5; pointer-events:none; width:min(358px,calc(100vw - 24px)); }
.map-tooltip [data-control-scope],.map-tooltip button { display:none; }
#map-inspector { position:relative; margin:0 .7rem .7rem; box-shadow:none; background:#f6faf7; }
.map-close { position:absolute; right:.65rem; top:.5rem; padding:.08rem .5rem; font-size:1.1rem; }
.map-selection h3 { padding-right:2rem; }
.map-fields { margin:.45rem 0; display:grid; gap:.2rem; font-size:.78rem; }
.map-fields div { display:grid; grid-template-columns:minmax(80px,29%) 1fr; gap:.35rem; }
.map-fields dt { color:var(--sub); }
.map-fields dd { margin:0; overflow-wrap:anywhere; }
.map-tooltip h4,.map-selection h4 { font-size:.78rem; margin:.5rem 0 .15rem; }
.map-tooltip h4 small,.map-selection h4 small { display:inline; font-weight:400; }
.map-arrivals { margin:0; padding:0; list-style:none; font-size:.76rem; }
.map-arrivals li { display:flex; flex-wrap:wrap; justify-content:space-between; gap:.25rem .7rem; }
.map-arrivals a { overflow-wrap:anywhere; }
.map-arrivals time { white-space:nowrap; color:var(--sub); }
.map-actions { display:flex; align-items:center; flex-wrap:wrap; gap:.6rem; margin-top:.55rem; font-size:.78rem; }
.map-action { background:#e1eee8; }
#routes [hidden] { display:none; }
#recent td:first-child { font-weight:650; }
#recent .table-scroll { border:1px solid var(--line); border-radius:8px; }
#recent tbody tr:last-child td { border-bottom:none; }
#recent .map-note { margin-top:.4rem; }
"""

MAP_SCRIPT = r"""
<script>
(() => {
  const map = document.getElementById('routes');
  const pane = map.querySelector('#map-inspector');
  const selection = pane.querySelector('.map-selection');
  const close = pane.querySelector('.map-close');
  const tooltip = map.querySelector('.map-tooltip');
  const search = map.querySelector('#route-search');
  const count = map.querySelector('#route-count');
  const empty = map.querySelector('.map-no-routes');
  const rows = [...map.querySelectorAll('.map-row')];
  search.hidden = false;
  search.addEventListener('input', () => {
    const words = search.value.trim().toLowerCase().split(/\s+/);
    let visible = 0;
    for (const row of rows) {
      const name = row.dataset.routeSearch.toLowerCase();
      row.hidden = !words.every(word => name.includes(word));
      if (!row.hidden) visible++;
    }
    hidePreview();
    if (selected && selected.closest('.map-row').hidden) deselect(false);
    empty.hidden = visible > 0;
    count.textContent = visible === rows.length ? rows.length + ' routes' : visible + ' of ' + rows.length + ' routes';
  });
  let selected;
  let previewed;
  function hidePreview() {
    previewed = undefined;
    tooltip.hidden = true;
  }
  function preview(button) {
    if (button === selected || button === previewed) return;
    previewed = button;
    tooltip.replaceChildren(button.nextElementSibling.content.cloneNode(true));
    tooltip.hidden = false;
    const anchor = button.getBoundingClientRect();
    const top = anchor.bottom + tooltip.offsetHeight + 14 < window.innerHeight
      ? anchor.bottom + 6 : Math.max(8, anchor.top - tooltip.offsetHeight - 6);
    tooltip.style.top = top + 'px';
    tooltip.style.left = Math.max(8, Math.min(anchor.left, window.innerWidth - tooltip.offsetWidth - 8)) + 'px';
  }
  function deselect(returnFocus) {
    if (!selected) return;
    const previous = selected;
    previous.setAttribute('aria-expanded', 'false');
    pane.hidden = true;
    selection.replaceChildren();
    if (returnFocus) previous.focus({preventScroll:true});
    selected = undefined;
  }
  for (const button of map.querySelectorAll('.map-select')) {
    button.addEventListener('pointerenter', event => { if (event.pointerType !== 'touch') preview(button); });
    button.addEventListener('pointerleave', hidePreview);
    button.addEventListener('focus', () => preview(button));
    button.addEventListener('blur', hidePreview);
    button.addEventListener('click', () => {
      hidePreview();
      if (button === selected) {
        deselect(false);
        return;
      }
      deselect(false);
      selected = button;
      button.setAttribute('aria-expanded', 'true');
      selection.replaceChildren(button.nextElementSibling.content.cloneNode(true));
      pane.hidden = false;
      const heading = selection.querySelector('h3');
      heading.tabIndex = -1;
      heading.focus({preventScroll:true});
      pane.scrollIntoView({block:'nearest'});
    });
  }
  close.addEventListener('click', () => deselect(true));
  map.addEventListener('keydown', event => {
    if (event.key !== 'Escape') return;
    hidePreview();
    if (pane.contains(event.target)) deselect(true);
  });
  window.addEventListener('scroll', hidePreview, {capture:true, passive:true});
  window.addEventListener('resize', hidePreview);
})();
</script>
"""
