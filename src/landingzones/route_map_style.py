"""Styles and interactions for the transfer topology and run journeys."""

MAP_CSS = """
.map-heading { display:flex; align-items:baseline; justify-content:space-between; gap:.75rem; margin:.95rem 0 .55rem; }
.map-heading h2 { margin:0; font-size:1.22rem; }
.map-heading > span,.map-filter,.map-note { color:var(--sub); font-size:.8rem; }
.map-shell { background:#fff; border:1px solid var(--line); border-radius:12px; }
.map-flow-scroll { overflow-x:auto; border-radius:11px; }
.map-flow { min-width:var(--map-width); padding:1rem; }
.map-flow-grid { display:grid; grid-template-columns:var(--map-tracks); gap:.45rem; }
.map-flow-top { align-items:start; border-radius:8px;
 background:radial-gradient(circle,#d4e4dc 1px,transparent 1px) #f6f9f7;
 background-size:16px 16px; }
.map-flow-step { display:grid; gap:.3rem; min-width:0; }
.map-icon { display:block; flex:none; width:16px; height:16px; }
.map-node { display:flex; align-items:center; justify-content:center; gap:.4rem; width:100%;
 padding:.55rem .4rem; border:1px solid #acbfb7; border-radius:8px; background:white;
 font-size:.84rem; font-weight:680; }
.map-node span { min-width:0; overflow:hidden; text-overflow:ellipsis; white-space:nowrap; }
.map-node .map-icon { color:var(--teal); }
.map-node[data-highlight],.map-node[aria-expanded="true"] { border-color:#19866a; background:#e2f4e9; }
.map-flow-arrow { position:relative; border:1px solid #d5dad8; border-radius:6px; background:#f0f2f1;
 color:#5c6965; text-align:center; font-size:.78rem; padding:.63rem .32rem .25rem; overflow-wrap:anywhere; }
.map-flow-arrow small { font-size:.68rem; }
.map-flow-arrow.scanning { background:#e9f1fb; color:#254e7a; border-color:#9bb8d7; }
.map-flow-arrow.active { background:#fff3d4; color:#825917; border-color:#d6b96b; }
.map-flow-arrow.completed { background:#e6f4ea; color:#09634e; border-color:#a3c8b3; }
.map-flow-arrow[data-direction="local"] { padding:.24rem .32rem; }
.map-flow-arrow:not([data-direction="local"])::before { content:""; position:absolute;
 inset:.33rem .58rem auto; border-top:2px solid currentColor; }
.map-flow-arrow:not([data-direction="local"])::after { content:""; position:absolute; width:.38rem;
 height:.38rem; top:.18rem; right:.49rem; border:solid currentColor;
 border-width:2px 2px 0 0; transform:rotate(45deg); }
.map-flow-arrow[data-direction="reverse"]::after { right:auto; left:.49rem; transform:rotate(225deg); }
.map-flow-arrow.idle::before,.map-flow-arrow.idle::after { opacity:.5; }
.map-flow > section { border-top:1px solid var(--line); margin-top:.85rem; padding-top:.05rem; scroll-margin-top:.6rem; }
.map-flow > section .map-heading { margin:.6rem 0 .45rem; }
.map-flow-runs { display:grid; align-content:start; gap:.3rem; min-width:0; list-style:none; margin:0; padding:0; }
.map-transfer { min-width:0; border:1px solid #dce5e0; border-left:3px solid #9abb9f;
 border-radius:6px; padding:.32rem .45rem; background:var(--panel); font-size:.78rem; overflow-wrap:anywhere; }
.map-transfer.scanning { border-left-color:#7199c5; }
.map-transfer.scan-failed { border-color:#e1b5ad; border-left-color:var(--red); background:#fff1ee; }
.map-transfer.scan-failed strong,.map-transfer.scan-failed small { color:var(--red); }
.map-transfer.active { border-left-color:#d6b96b; padding:0; }
.map-transfer a { font-weight:650; }
.map-transfer small { font-size:.7rem; }
.map-transfer summary { cursor:pointer; padding:.32rem .45rem; }
.map-transfer summary small { margin-top:.08rem; }
.map-transfer-details { padding:.35rem .45rem; border-top:1px solid var(--line); }
.map-transfer .journey { display:grid; padding:0 0 .35rem; }
.map-transfer .map-note { margin:0 0 .35rem; }
.map-flow-step[data-highlight],.map-flow-runs[data-highlight] {
 outline:2px solid #19866a55; outline-offset:2px; border-radius:6px;
}
.map-preview { min-height:2.6rem; padding:.45rem .85rem; border-bottom:1px solid #e0e9e4;
 display:flex; align-items:center; flex-wrap:wrap; gap:.15rem .65rem; font-size:.8rem; color:var(--sub); }
.map-preview span { overflow-wrap:anywhere; } .map-preview strong { color:var(--ink); }
.map-route-picker { position:relative; }
.map-route-picker summary { cursor:pointer; padding:.28rem .65rem; border:1px solid var(--line);
 border-radius:6px; background:var(--panel); font-size:.8rem; }
.map-route-panel { position:absolute; inset:calc(100% + .35rem) 0 auto auto; z-index:2;
 width:min(24rem,calc(100vw - 2rem)); border:1px solid var(--line); border-radius:8px;
 background:var(--panel); box-shadow:0 6px 22px #19392f25; }
.map-filter { display:flex; align-items:center; gap:.55rem; justify-content:space-between;
 padding:.45rem .65rem; border-bottom:1px solid #e0e9e4; }
.map-filter input { min-width:0; width:100%; font-size:.8rem; padding:.33rem .45rem; }
.map-filter span { flex:none; }
.map-routes { list-style:none; margin:0; padding:.3rem; max-height:min(350px,50vh); overflow:auto; }
.map-route-group summary { display:flex; justify-content:space-between; gap:.5rem; border-color:transparent;
 background:#eef4f0; margin:.2rem; }
.map-route-group summary::before { content:"▸"; }
.map-route-group[open] summary::before { content:"▾"; }
.map-route-group summary span { margin-left:auto; color:var(--sub); }
.map-route-group ul { list-style:none; margin:0; padding:0 .25rem .25rem; }
.map-route + .map-route { margin-top:.15rem; }
.map-route-button { width:100%; display:block; padding:.38rem .55rem; text-align:left; background:#fff;
 border:1px solid transparent; border-radius:6px; overflow-wrap:anywhere; }
.map-route-button:hover,.map-route-button[aria-expanded="true"],.map-route-button[data-highlight] {
 background:#e7f4ed; border-color:#97c3b0; }
.map-route-button:focus-visible { outline-offset:-2px; }
.map-route-name { font-size:.82rem; font-weight:650; }
.map-route-button small { font-size:.74rem; }
.map-no-routes { padding:.65rem; }
#map-inspector { position:relative; padding:.75rem .9rem; border-bottom:1px solid var(--line);
 border-radius:11px 11px 0 0; background:#f6faf7; }
.map-close { position:absolute; right:.65rem; top:.5rem; padding:.08rem .5rem; font-size:1.1rem; }
.map-selection h3 { padding-right:2rem; }
.map-fields { margin:.45rem 0; display:grid; gap:.2rem; font-size:.78rem; }
.map-fields div { display:grid; grid-template-columns:minmax(80px,10em) 1fr; gap:.35rem; }
.map-fields dt { color:var(--sub); }
.map-fields dd { margin:0; overflow-wrap:anywhere; }
.map-selection h4 { font-size:.78rem; margin:.5rem 0 .15rem; }
.map-selection h4 small { display:inline; font-weight:400; }
.map-arrivals { margin:0; padding:0; list-style:none; font-size:.76rem; }
.map-arrivals li { display:flex; flex-wrap:wrap; justify-content:space-between; gap:.25rem .7rem; }
.map-arrivals a { overflow-wrap:anywhere; }
.map-arrivals time { white-space:nowrap; color:var(--sub); }
.map-actions { display:flex; align-items:center; flex-wrap:wrap; gap:.6rem; margin-top:.55rem; font-size:.78rem; }
.map-action { background:#e1eee8; }
.map-tag { display:inline-block; background:#e9f3ef; border:1px solid #cfe2d9; color:#285a4d;
 border-radius:4px; padding:.03rem .35rem; font-size:.74rem; overflow-wrap:anywhere; }
.run-route-group { font-size:.73rem; font-weight:400; overflow-wrap:anywhere; }
.journey { list-style:none; display:flex; flex-wrap:wrap; gap:.42rem; padding:0 .85rem .75rem; margin:0; }
.journey-stage { flex:1 1 124px; min-width:0; border:1px solid #dfe8e3; border-radius:6px; background:#f6f8f6;
 padding:.35rem .5rem; overflow-wrap:anywhere; }
.journey-stage strong { font-size:.83rem; display:block; }
.journey-stage small { font-size:.72rem; }
.journey-stage.active { background:#e7f6ec; border-color:#65a68e; }
.journey-stage.upcoming { border-style:dashed; }
.stage-status { display:block; font-size:.73rem; font-weight:650; color:var(--sub); }
.journey-stage.active .stage-status,.journey-stage.completed .stage-status { color:var(--teal); }
.detail-journey { background:radial-gradient(circle,#d4e4dc 1px,transparent 1px) #f6f9f7;
 background-size:16px 16px; border:1px solid var(--line); border-radius:10px; padding:1rem; }
.detail-chain { list-style:none; display:flex; flex-wrap:wrap; align-items:start; gap:.45rem;
 margin:0; padding:0; }
.detail-chain+.detail-chain { margin-top:.75rem; padding-top:.75rem; border-top:1px solid var(--line); }
.detail-node { min-width:min(8rem,100%); max-width:100%; display:grid; gap:.25rem; padding:.4rem;
 border:1px solid #acbfb7; border-radius:8px; background:#fff; }
.detail-system { display:flex; align-items:center; gap:.4rem; padding:.2rem .35rem; overflow-wrap:anywhere; }
.detail-system .map-icon { color:var(--teal); }
.detail-hop { display:block; min-width:0; padding:.18rem .35rem; border:1px solid transparent;
 border-radius:5px; font-size:.8rem; color:var(--sub); text-decoration:none; overflow-wrap:anywhere; }
.detail-hop small { font-size:.72rem; }
.detail-hop.completed,.detail-hop.delivered { color:var(--teal); background:#edf7f0; }
.detail-hop.failed,.detail-hop.cancelled { color:var(--red); background:#fff1ee; }
.detail-hop.active,.detail-hop.stale,.detail-hop.waiting,.detail-hop.warning,.detail-hop.paused {
 color:var(--amber); background:#fbf2df; }
.detail-hop[aria-current] { border-color:currentColor; }
.detail-hop:hover { text-decoration:underline; }
.detail-edge { min-width:min(7rem,100%); max-width:100%; align-self:start; }
.detail-edge .detail-hop { text-align:center; position:relative; padding-top:.65rem; }
.detail-edge .detail-hop::before { content:""; position:absolute; inset:.32rem .62rem auto .5rem;
 border-top:2px solid currentColor; }
.detail-edge .detail-hop::after { content:""; position:absolute; width:.4rem; height:.4rem;
 top:.17rem; right:.49rem; border:solid currentColor; border-width:2px 2px 0 0; transform:rotate(45deg); }
@media(max-width:700px) {
 .detail-chain { flex-direction:column; align-items:stretch; }
 .detail-edge { align-self:stretch; }
 .detail-edge .detail-hop { text-align:left; padding:.18rem .35rem .18rem 1.75rem; }
 .detail-edge .detail-hop::before { position:absolute; inset:.25rem auto .3rem .85rem;
  border-top:0; border-left:2px solid currentColor; margin:0; }
 .detail-edge .detail-hop::after { inset:auto auto .3rem .65rem; transform:rotate(135deg); }
}
#transfer-overview [hidden] { display:none; }
"""

MAP_SCRIPT = r"""
<script>
(() => {
  const overview = document.getElementById('transfer-overview');
  const preview = overview.querySelector('.map-preview');
  const routes = [...overview.querySelectorAll('.map-route-button')];
  const nodes = [...overview.querySelectorAll('.map-node')];
  const cells = [...overview.querySelectorAll('[data-map-step]')];
  const search = overview.querySelector('#route-search');
  const routeGroups = [...overview.querySelectorAll('.map-route-group')];
  const count = overview.querySelector('#route-count');
  const empty = overview.querySelector('.map-no-routes');
  const pane = overview.querySelector('#map-inspector');
  const selection = pane.querySelector('.map-selection');
  let selected, hovered, focused;

  function update() {
    const target = hovered || focused || selected;
    const route = target?.classList.contains('map-route-button') ? target : undefined;
    const step = route?.dataset.routeStep ?? target?.dataset.mapStep;
    for (const cell of cells) cell.toggleAttribute('data-highlight', cell.dataset.mapStep === step);
    for (const node of nodes) {
      const id = node.dataset.nodeId;
      node.toggleAttribute('data-highlight', node === target || route?.dataset.source === id || route?.dataset.target === id);
    }
    preview.hidden = !route;
    preview.replaceChildren();
    if (route) preview.append(route.parentElement.querySelector('.map-path').content.cloneNode(true));
  }

  function deselect(restoreFocus) {
    if (!selected) return;
    const previous = selected;
    selected = undefined;
    previous.setAttribute('aria-expanded', 'false');
    pane.hidden = true;
    selection.replaceChildren();
    if (restoreFocus) previous.focus({preventScroll:true});
  }

  function track(target) {
    target.addEventListener('pointerenter', event => {
      if (event.pointerType === 'touch') return;
      hovered = target;
      update();
    });
    target.addEventListener('pointerleave', () => {
      if (hovered === target) hovered = undefined;
      update();
    });
    target.addEventListener('focusin', () => {
      focused = target;
      hovered = undefined;
      update();
    });
    target.addEventListener('focusout', event => {
      if (focused === target && !target.contains(event.relatedTarget)) focused = undefined;
      update();
    });
  }

  for (const button of [...nodes, ...routes]) {
    track(button);
    button.addEventListener('click', event => {
      if (selected === button) {
        deselect(false);
      } else {
        deselect(false);
        selected = button;
        button.setAttribute('aria-expanded', 'true');
        selection.replaceChildren(button.nextElementSibling.content.cloneNode(true));
        pane.hidden = false;
        if (event.detail === 0) {
          const heading = selection.querySelector('h3');
          heading.tabIndex = -1;
          heading.focus();
        } else {
          pane.scrollIntoView({block:'nearest'});
        }
      }
      update();
    });
  }
  for (const cell of cells) track(cell);

  search.hidden = false;
  search.addEventListener('input', () => {
    const words = search.value.trim().toLowerCase().split(/\s+/);
    let visible = 0;
    for (const route of routes) {
      const entry = route.parentElement;
      entry.hidden = !words.every(word => entry.dataset.routeSearch.toLowerCase().includes(word));
      if (!entry.hidden) visible++;
      if (entry.hidden && selected === route) deselect(false);
      if (entry.hidden && hovered === route) hovered = undefined;
      if (entry.hidden && focused === route) focused = undefined;
    }
    for (const group of routeGroups) {
      group.hidden = !group.querySelector('.map-route:not([hidden])');
      if (!group.hidden && search.value.trim()) group.open = true;
    }
    empty.hidden = visible > 0;
    count.textContent = visible === routes.length ? routes.length + ' routes' : visible + ' of ' + routes.length + ' routes';
    update();
  });
  pane.querySelector('.map-close').addEventListener('click', () => { deselect(true); update(); });
  overview.addEventListener('keydown', event => {
    if (event.key === 'Escape' && selected) {
      deselect(pane.contains(event.target));
      update();
    }
  });
})();
</script>
"""
