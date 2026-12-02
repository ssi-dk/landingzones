"""Styles and interactions for the transfer topology and run journeys."""

MAP_CSS = """
.map-heading { display:flex; align-items:baseline; justify-content:space-between; gap:.75rem; margin:.95rem 0 .55rem; }
.map-heading h2 { margin:0; font-size:1.22rem; }
.map-heading > span,.map-filter,.map-note { color:var(--sub); font-size:.8rem; }
.map-shell { background:#fff; border:1px solid var(--line); border-radius:12px; }
.map-layout { display:grid; grid-template-columns:minmax(0,1fr) clamp(220px,32%,345px); }
.map-diagram { display:flex; flex-direction:column; min-width:0; }
.map-graph { position:relative; flex:1; min-height:max(175px,var(--label-height,0px));
 background:radial-gradient(circle,#d4e4dc 1px,transparent 1px) #f6f9f7;
 background-size:16px 16px; border-radius:11px 0 0 0; }
.map-connections { position:absolute; inset:0; width:100%; height:100%; pointer-events:none; }
.map-nodes { position:relative; display:flex; flex-wrap:wrap; justify-content:center; align-content:center;
 gap:3.5rem clamp(1.3rem,3.8vw,4rem); padding:3.15rem 1rem; }
.map-icon { display:block; flex:none; width:16px; height:16px; }
.map-node { display:flex; flex-direction:column; align-items:center; justify-content:center; gap:.45rem;
 min-width:min(95px,100%); max-width:100%; padding:.65rem .85rem;
 border:1px solid #acbfb7; border-radius:10px; background:white; box-shadow:0 2px 6px #17372d13;
 font-size:.85rem; font-weight:680; overflow-wrap:anywhere; }
.map-node .map-icon { color:#30685b; width:21px; height:21px; }
.map-node[data-highlight],.map-node[aria-expanded="true"] { border-color:#19866a; background:#e2f4e9;
 box-shadow:0 0 0 2px #19866a50; color:#064e3d; }
.map-edge-stack { position:relative; display:grid; justify-items:center; gap:.2rem; width:max-content;
 max-width:min(175px,calc(100% - 1rem)); padding:0; margin:0 auto .5rem; list-style:none; }
.map-positioned .map-edge-stack { position:absolute; margin:0; }
.map-edge-stack li { min-width:0; max-width:100%; }
.map-edge-stack[data-displaced]::before { content:attr(aria-label); font-size:.66rem; color:var(--sub);
 text-align:center; overflow-wrap:anywhere; }
.map-edge-run { display:block; padding:.15rem .48rem; background:#e9f6ee; border:1px solid #9dc9b7;
 border-radius:5px; font-size:.72rem; line-height:1.35; font-weight:650; overflow-wrap:anywhere; text-decoration:none; }
.map-edge-run:hover,.map-edge-run[data-highlight] { background:#cff0dd; border-color:#399276; text-decoration:underline; }
.map-edge-phase { color:#285a4d; text-align:center; font-size:.66rem; line-height:1.35; }
.map-edge-completed { display:block; padding:.15rem .48rem; background:#fff; border:1px solid #9dc9b7;
 border-radius:5px; font-size:.72rem; color:#285a4d; font-weight:650; white-space:nowrap; }
.map-edge-completed:hover,.map-edge-completed[aria-expanded="true"] { background:#e2f4e9; border-color:#399276; }
.map-preview { min-height:3rem; padding:.55rem .85rem; border-top:1px solid #e0e9e4;
 display:flex; align-items:center; flex-wrap:wrap; gap:.15rem .65rem; font-size:.8rem; color:var(--sub); }
.map-preview span { overflow-wrap:anywhere; } .map-preview strong { color:var(--ink); }
.map-route-panel { display:flex; flex-direction:column; min-width:0; border-left:1px solid var(--line); }
.map-filter { display:flex; align-items:center; gap:.55rem; justify-content:space-between;
 padding:.45rem .65rem; border-bottom:1px solid #e0e9e4; }
.map-filter input { min-width:0; width:100%; font-size:.8rem; padding:.33rem .45rem; }
.map-filter span { flex:none; }
.map-routes { list-style:none; margin:0; padding:.3rem; max-height:218px; overflow:auto;
 border-radius:0 0 10px 0; }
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
.map-tag { display:inline-block; background:#e9f3ef; border:1px solid #cfe2d9; color:#285a4d;
 border-radius:4px; padding:.03rem .35rem; font-size:.74rem; overflow-wrap:anywhere; }
.transfer-card { min-width:0; border:1px solid var(--line); background:white; border-radius:9px; }
.transfer-card[data-highlight] { border-color:#398e73; box-shadow:0 0 0 2px #19866a46; }
.transfer-card summary { display:flex; align-items:center; flex-wrap:wrap; gap:.3rem .6rem; padding:.63rem .85rem;
 cursor:pointer; border-radius:8px; }
.transfer-card summary:hover,.transfer-card summary:focus-visible { background:#eef7f1; }
.transfer-card summary:focus-visible { outline:3px solid #c08816; outline-offset:2px; }
.transfer-name { font-weight:700; overflow-wrap:anywhere; }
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
.transfer-card > .map-note { margin:0 .85rem .75rem; }
#transfer-overview [hidden] { display:none; }
#recent td:first-child { font-weight:650; }
#recent .table-scroll { border:1px solid var(--line); border-radius:8px; }
#recent tbody tr:last-child td { border-bottom:none; }
#recent .map-note { margin-top:.4rem; }
@media(max-width:720px) {
 .map-layout { grid-template-columns:minmax(0,1fr); }
 .map-graph { border-radius:11px 11px 0 0; min-height:max(140px,var(--label-height,0px)); }
 .map-nodes { gap:1.9rem 1.2rem; padding:2rem .8rem; }
 .map-node { padding:.5rem .7rem; }
 .map-route-panel { border-left:0; border-top:1px solid var(--line); }
 .map-routes { max-height:128px; }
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
  const cards = [...overview.querySelectorAll('.transfer-card')];
  const stacks = new Map([...graph.querySelectorAll('.map-edge-stack')].map(stack => [stack.dataset.edge, stack]));
  const links = [...graph.querySelectorAll('.map-edge-run')];
  const completedButtons = [...graph.querySelectorAll('.map-edge-completed')];
  const linkCards = new Map(links.map(link => [link, document.getElementById(link.hash.slice(1))]));
  const edgeKey = route => route.dataset.source + ':' + route.dataset.target;
  const routesById = new Map(routes.map(route => [route.dataset.routeId, route]));
  const edgeRoutes = new Map(routes.map(route => [edgeKey(route), route]));
  const cardRoutes = new Map(cards.map(card => [card,
    new Map(card.dataset.journeyRoutes.split(' ').filter(Boolean).map(entry => {
      const [id, status] = entry.split(':');
      return [routesById.get(id), status];
    }))
  ]));
  const search = overview.querySelector('#route-search');
  const count = overview.querySelector('#route-count');
  const empty = overview.querySelector('.map-no-routes');
  const pane = overview.querySelector('#map-inspector');
  const selection = pane.querySelector('.map-selection');
  let selected, hovered, focused;
  let highlighted = new Map();
  const edgeStyles = {
    base: ['#9eb9af', 1], upcoming: ['#66837b', 1.6], observed: ['#48796d', 1.7], running: ['#27896f', 1.9],
    completed: ['#48796d', 1.7], active: ['#08755b', 2.5],
  };

  function draw() {
    if (!context) return;
    graph.classList.add('map-positioned');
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
    const anchors = new Map();
    function anchor(box, control) {
      const dx = control.x - box.x;
      const dy = control.y - box.y;
      const factor = 1 / Math.max(Math.abs(dx) / box.w, Math.abs(dy) / box.h);
      return {x: box.x + dx * factor, y: box.y + dy * factor};
    }
    function edge(route, status) {
      const { source, target } = route.dataset;
      const key = edgeKey(route);
      const hasRuns = stacks.has(key);
      const a = boxes[Number(source)];
      const b = boxes[Number(target)];
      let control, start, end;
      if (a === b) {
        const side = hasRuns ? 1 : -1;
        control = {x:a.x, y:a.y + side * (a.h + 32)};
        start = {x:a.x - a.w / 2, y:a.y + side * a.h};
        end = {x:a.x + a.w / 2, y:a.y + side * a.h};
      } else {
        const dx = b.x - a.x;
        const dy = b.y - a.y;
        const size = Math.hypot(dx, dy);
        let bend = Math.min(93, Math.max(50, size * .29));
        const reverseHasRuns = stacks.has(target + ':' + source);
        if (Math.abs(dy) < 5 && hasRuns !== reverseHasRuns) {
          bend *= Math.sign(dx) * (hasRuns ? -1 : 1);
        }
        control = {x: Math.max(6, Math.min(rect.width - 6, (a.x + b.x) / 2 + dy * bend / size)),
                   y: Math.max(6, Math.min(rect.height - 6, (a.y + b.y) / 2 - dx * bend / size))};
        start = anchor(a, control);
        end = anchor(b, control);
      }
      if (hasRuns) {
        anchors.set(key, {x: (start.x + 2 * control.x + end.x) / 4,
                          y: (start.y + 2 * control.y + end.y) / 4});
      }
      const [color, width] = edgeStyles[status];
      context.strokeStyle = context.fillStyle = color;
      context.lineWidth = width;
      context.setLineDash(status === 'upcoming' ? [4, 4] : []);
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
    const selectedEdges = new Map([...stacks].map(([key, stack]) => [key, [edgeRoutes.get(key), stack.dataset.state]]));
    for (const [route, status] of highlighted) {
      const pair = edgeKey(route);
      if (!selectedEdges.has(pair) || edgeStyles[status][1] > edgeStyles[selectedEdges.get(pair)[1]][1]) {
        selectedEdges.set(pair, [route, status]);
      }
    }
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
    placeStacks(rect.width, boxes, anchors);
  }

  function placeStacks(width, boxes, anchors) {
    const occupied = boxes.map(box => ({left: box.x - box.w, right: box.x + box.w,
                                        top: box.y - box.h, bottom: box.y + box.h}));
    let bottom = 0;
    for (const [key, anchor] of [...anchors].sort((a, b) => a[1].y - b[1].y || a[1].x - b[1].x)) {
      const stack = stacks.get(key);
      stack.removeAttribute('data-displaced');
      stack.style.width = '';
      const initialTop = anchor.y + 6;
      let top = initialTop;
      const stackWidth = stack.offsetWidth;
      stack.style.width = stackWidth + 'px';
      const left = Math.max(8, Math.min(width - stackWidth - 8, anchor.x - stackWidth / 2));
      const right = left + stackWidth;
      let height = stack.offsetHeight;
      for (const box of occupied.sort((a, b) => a.top - b.top)) {
        if (left < box.right + 5 && right > box.left - 5 && top < box.bottom + 5 && top + height > box.top - 5) {
          top = box.bottom + 5;
          if (top > initialTop + 12 && !stack.hasAttribute('data-displaced')) {
            stack.setAttribute('data-displaced', '');
            height = stack.offsetHeight;
          }
        }
      }
      stack.style.left = left + 'px';
      stack.style.top = top + 'px';
      occupied.push({left, right, top, bottom: top + height});
      bottom = Math.max(bottom, top + height + 10);
    }
    graph.style.setProperty('--label-height', Math.ceil(bottom) + 'px');
  }

  function update() {
    const target = hovered || focused || selected;
    const picked = target?.classList.contains('map-route-button') ? target : undefined;
    const linkCard = linkCards.get(target);
    const card = target?.closest('.transfer-card') || linkCard;
    highlighted = picked ? new Map([[picked, 'active']]) : cardRoutes.get(card) || new Map();
    if (linkCard) {
      const edge = target.closest('.map-edge-stack').dataset.edge;
      highlighted = new Map([...highlighted].filter(([route, status]) => status === 'active' && edgeKey(route) === edge));
    }
    const litNodes = new Set([...highlighted.keys()].flatMap(route => [route.dataset.source, route.dataset.target]));
    if (target?.dataset.nodeId !== undefined) litNodes.add(target.dataset.nodeId);
    if (target?.dataset.edge) for (const id of target.dataset.edge.split(':')) litNodes.add(id);
    for (const node of nodes) node.toggleAttribute('data-highlight', litNodes.has(node.dataset.nodeId));
    for (const route of routes) route.toggleAttribute('data-highlight', highlighted.has(route));
    for (const [run, journey] of cardRoutes) run.toggleAttribute('data-highlight', run === card || journey.has(picked));
    for (const [link, run] of linkCards) {
      link.toggleAttribute('data-highlight', run === card || cardRoutes.get(run).get(picked) === 'active');
    }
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
  for (const button of [...nodes, ...routes, ...completedButtons]) {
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
        } else if (button.dataset.edge) {
          pane.scrollIntoView({block:'nearest'});
        }
      }
      update();
    });
  }
  for (const card of cards) track(card);
  for (const [link, card] of linkCards) {
    track(link);
    link.addEventListener('click', event => {
      event.preventDefault();
      const details = card.querySelector('details');
      details.open = true;
      details.querySelector('summary').focus({preventScroll:true});
      card.scrollIntoView({block:'nearest'});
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
