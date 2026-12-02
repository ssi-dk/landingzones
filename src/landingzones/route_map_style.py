"""Styles and interactions for the transfer topology and run journeys."""

MAP_CSS = """
.map-heading { display:flex; align-items:baseline; justify-content:space-between; gap:.75rem; margin:.95rem 0 .55rem; }
.map-heading h2 { margin:0; font-size:1.22rem; }
.map-heading > span,.map-filter,.map-note { color:var(--sub); font-size:.8rem; }
.map-shell { background:#fff; border:1px solid var(--line); border-radius:12px; }
.map-graph { position:relative;
 background:radial-gradient(circle,#d4e4dc 1px,transparent 1px) #f6f9f7;
 background-size:16px 16px; border-radius:11px 11px 0 0; }
.map-connections { position:absolute; inset:0; width:100%; height:100%; pointer-events:none; }
.map-nodes { position:relative; display:grid; align-items:center; grid-template-columns:minmax(0,1fr);
 min-height:clamp(340px,52vh,620px); padding:3.5rem clamp(1rem,5vw,4rem); }
.map-nodes.with-sequencers { grid-template-columns:minmax(0,max-content) minmax(0,1fr);
 column-gap:min(var(--map-step-gap,5rem),24%); }
.map-sequencers { display:flex; flex-direction:column; gap:1.75rem; align-items:stretch; }
.map-systems { display:flex; flex-wrap:wrap; justify-content:center; align-items:center;
 gap:4.5rem min(var(--map-step-gap,5rem),max(1.5rem,calc(100% - 14rem))); }
.map-icon { display:block; flex:none; width:16px; height:16px; }
.map-node { display:flex; flex-direction:column; align-items:center; justify-content:center; gap:.45rem;
 min-width:min(95px,100%); max-width:100%; padding:.65rem .85rem;
 border:1px solid #acbfb7; border-radius:10px; background:white; box-shadow:0 2px 6px #17372d13;
 font-size:.85rem; font-weight:680; overflow-wrap:anywhere; }
.map-node .map-icon { color:#30685b; width:21px; height:21px; }
.map-node[data-highlight],.map-node[aria-expanded="true"] { border-color:#19866a; background:#e2f4e9;
 box-shadow:0 0 0 2px #19866a50; color:#064e3d; }
.map-preview { min-height:2.6rem; padding:.45rem .85rem; border-top:1px solid #e0e9e4;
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
#map-inspector { position:relative; padding:.75rem .9rem; border-top:1px solid var(--line);
 border-radius:0 0 11px 11px; background:#f6faf7; }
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
.map-section-tools { display:flex; align-items:center; justify-content:flex-end; flex-wrap:wrap; gap:.25rem .75rem;
 color:var(--sub); font-size:.8rem; }
.map-layer { display:inline-flex; align-items:center; gap:.35rem; cursor:pointer; }
.map-layer input { width:auto; margin:0; accent-color:var(--teal); }
.map-layer-line { width:1rem; border-top:2px solid #08755b; }
.map-layer-line.completed { border-top:2px dashed #527983; }
.map-tag { display:inline-block; background:#e9f3ef; border:1px solid #cfe2d9; color:#285a4d;
 border-radius:4px; padding:.03rem .35rem; font-size:.74rem; overflow-wrap:anywhere; }
.transfer-card { min-width:0; border:1px solid var(--line); background:white; border-radius:9px; }
.transfer-card[data-highlight] { border-color:#398e73; box-shadow:0 0 0 2px #19866a46; }
.transfer-card summary { display:flex; align-items:center; flex-wrap:wrap; gap:.3rem .6rem; padding:.63rem .85rem;
 cursor:pointer; border-radius:8px; }
.transfer-card summary:hover,.transfer-card summary:focus-visible { background:#eef7f1; }
.transfer-card summary:focus-visible { outline:3px solid #c08816; outline-offset:2px; }
.transfer-name { font-weight:700; overflow-wrap:anywhere; }
.run-route-group { font-size:.73rem; font-weight:400; overflow-wrap:anywhere; }
.transfer-detail-label { margin-left:auto; color:var(--teal); font-size:.78rem; }
.transfer-detail-label::after { content:" ▾"; }
.transfer-card details[open] .transfer-detail-label::after { content:" ▴"; }
.transfer-details { padding:.55rem .85rem .75rem; border-top:1px solid #e0e9e4; }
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
.transfer-card .map-note { margin:0 .85rem .75rem; }
#transfer-overview [hidden] { display:none; }
#recent td:first-child { font-weight:650; }
#recent .table-scroll { border:1px solid var(--line); border-radius:8px; }
#recent tbody tr:last-child td { border-bottom:none; }
#recent tr[data-highlight] { background:#e7f2ef; }
#current,#recent { margin-top:1.8rem; }
@media(max-width:720px) {
 .map-nodes { min-height:clamp(280px,49vh,480px); padding:3rem .8rem; }
 .map-nodes.with-sequencers { column-gap:min(var(--map-step-gap,5rem),14%); }
 .map-systems { row-gap:3.5rem; }
 .map-node { padding:.5rem .7rem; }
}
"""

MAP_SCRIPT = r"""
<script>
(() => {
  const overview = document.getElementById('transfer-overview');
  const graph = overview.querySelector('.map-graph');
  const canvas = graph.querySelector('canvas');
  const context = canvas.getContext('2d');
  const preview = overview.querySelector('.map-preview');
  const instruction = preview.firstElementChild.cloneNode(true);
  const routes = [...overview.querySelectorAll('.map-route-button')];
  const nodes = [...overview.querySelectorAll('.map-node')];
  const cards = [...overview.querySelectorAll('[data-journey-routes]')];
  const layers = [...overview.querySelectorAll('[data-map-layer]')];
  const edgeKey = route => route.dataset.source + ':' + route.dataset.target;
  const routesById = new Map(routes.map(route => [route.dataset.routeId, route]));
  const cardRoutes = new Map(cards.map(card => [card,
    new Map(card.dataset.journeyRoutes.split(' ').filter(Boolean).map(entry => {
      const [id, status] = entry.split(':');
      return [routesById.get(id), status];
    }))
  ]));
  const layerRoutes = new Map(layers.map(layer => [layer, [...cardRoutes].flatMap(([card, journey]) => {
    const state = layer.dataset.mapLayer;
    if (card.closest('section').id !== (state === 'active' ? 'current' : 'recent')) return [];
    return [...journey].filter(([, status]) => status === state);
  })]));
  const search = overview.querySelector('#route-search');
  const routeGroups = [...overview.querySelectorAll('.map-route-group')];
  const count = overview.querySelector('#route-count');
  const empty = overview.querySelector('.map-no-routes');
  const pane = overview.querySelector('#map-inspector');
  const selection = pane.querySelector('.map-selection');
  let selected, hovered, focused;
  let highlighted = new Map();
  const edgeStyles = {
    base: ['#9eb9af', 1], upcoming: ['#66837b', 1.6], observed: ['#48796d', 1.7],
    completed: ['#527983', 2], active: ['#08755b', 2.8],
  };

  if (context && routes.length) {
    const names = routes.map(route => route.querySelector('.map-route-name'));
    const font = getComputedStyle(names[0]);
    context.font = `${font.fontWeight} ${font.fontSize} ${font.fontFamily}`;
    const width = Math.max(...names.map(name => context.measureText(name.textContent).width));
    graph.style.setProperty('--map-step-gap', `${Math.ceil(width) + 32}px`);
  }

  function draw() {
    if (!context) return;
    const rect = graph.getBoundingClientRect();
    const scale = window.devicePixelRatio || 1;
    canvas.width = Math.round(rect.width * scale);
    canvas.height = Math.round(rect.height * scale);
    context.scale(scale, scale);
    const boxes = nodes.map(node => {
      const box = node.getBoundingClientRect();
      return {x: box.left + box.width / 2 - rect.left, y: box.top + box.height / 2 - rect.top,
              w: box.width / 2 + 4, h: box.height / 2 + 4};
    });
    function anchor(box, control) {
      const dx = control.x - box.x;
      const dy = control.y - box.y;
      const factor = 1 / Math.max(Math.abs(dx) / box.w, Math.abs(dy) / box.h);
      return {x: box.x + dx * factor, y: box.y + dy * factor};
    }
    function edge(route, status) {
      const { source, target } = route.dataset;
      const a = boxes[Number(source)];
      const b = boxes[Number(target)];
      let control, start, end;
      if (a === b) {
        control = {x:a.x, y:a.y + a.h + 32};
        start = {x:a.x - a.w / 2, y:a.y + a.h};
        end = {x:a.x + a.w / 2, y:a.y + a.h};
      } else {
        const dx = b.x - a.x;
        const dy = b.y - a.y;
        const size = Math.hypot(dx, dy);
        const bend = Math.min(88, Math.max(36, size * .21));
        control = {x: Math.max(6, Math.min(rect.width - 6, (a.x + b.x) / 2 + dy * bend / size)),
                   y: Math.max(6, Math.min(rect.height - 6, (a.y + b.y) / 2 - dx * bend / size))};
        start = anchor(a, control);
        end = anchor(b, control);
      }
      const [color, width] = edgeStyles[status];
      context.strokeStyle = context.fillStyle = color;
      context.lineWidth = width;
      context.setLineDash(status === 'completed' ? [7, 4] : status === 'upcoming' ? [3, 5] : []);
      context.beginPath();
      context.moveTo(start.x, start.y);
      context.quadraticCurveTo(control.x, control.y, end.x, end.y);
      context.stroke();
      const direction = Math.atan2(end.y - control.y, end.x - control.x);
      const arrow = status === 'base' ? 5 : 8;
      context.beginPath();
      context.moveTo(end.x, end.y);
      context.lineTo(end.x - arrow * Math.cos(direction - .53), end.y - arrow * Math.sin(direction - .53));
      context.lineTo(end.x - arrow * Math.cos(direction + .53), end.y - arrow * Math.sin(direction + .53));
      context.fill();
    }
    const selectedEdges = new Map();
    function selectEdge(route, status) {
      const pair = edgeKey(route);
      if (!selectedEdges.has(pair) || edgeStyles[status][1] > edgeStyles[selectedEdges.get(pair)[1]][1]) {
        selectedEdges.set(pair, [route, status]);
      }
    }
    for (const [layer, journey] of layerRoutes) {
      if (layer.checked) for (const [route, status] of journey) selectEdge(route, status);
    }
    for (const [route, status] of highlighted) selectEdge(route, status);
    const drawn = new Set(selectedEdges.keys());
    for (const route of routes) {
      const {source, target} = route.dataset;
      const pair = source + ':' + target;
      if (source !== target && !drawn.has(pair)) {
        edge(route, 'base');
        drawn.add(pair);
      }
    }
    for (const [route, status] of selectedEdges.values()) edge(route, status);
  }

  function update() {
    const target = hovered || focused || selected;
    const picked = target?.classList.contains('map-route-button') ? target : undefined;
    const card = target?.closest('[data-journey-routes]');
    highlighted = picked ? new Map([[picked, 'active']]) : cardRoutes.get(card) || new Map();
    const litNodes = new Set([...highlighted.keys()].flatMap(route => [route.dataset.source, route.dataset.target]));
    if (target?.dataset.nodeId !== undefined) litNodes.add(target.dataset.nodeId);
    for (const node of nodes) node.toggleAttribute('data-highlight', litNodes.has(node.dataset.nodeId));
    for (const route of routes) route.toggleAttribute('data-highlight', highlighted.has(route));
    for (const [run, journey] of cardRoutes) run.toggleAttribute('data-highlight', run === card || journey.has(picked));
    preview.replaceChildren(picked ? picked.parentElement.querySelector('.map-path').content.cloneNode(true) :
                                      instruction.cloneNode(true));
    draw();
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
  function track(target, focusTarget = target) {
    target.addEventListener('pointerenter', event => {
      if (event.pointerType === 'touch') return;
      hovered = target;
      update();
    });
    target.addEventListener('pointerleave', () => {
      if (hovered === target) hovered = undefined;
      update();
    });
    focusTarget.addEventListener('focusin', () => {
      focused = target;
      hovered = undefined;
      update();
    });
    focusTarget.addEventListener('focusout', event => {
      if (focused === target && !focusTarget.contains(event.relatedTarget)) focused = undefined;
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
  for (const card of cards) track(card);
  for (const layer of layers) {
    layer.parentElement.hidden = false;
    const key = 'landingzones.map-layer.' + layer.dataset.mapLayer;
    try {
      const saved = sessionStorage.getItem(key);
      if (saved !== null) layer.checked = saved === 'true';
    } catch (error) { /* Map layers still work when browser storage is unavailable. */ }
    layer.addEventListener('change', () => {
      try { sessionStorage.setItem(key, String(layer.checked)); }
      catch (error) { /* The current setting remains available until refresh. */ }
      update();
    });
  }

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
  new ResizeObserver(draw).observe(graph);
  update();
})();
</script>
"""
