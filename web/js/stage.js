// The round table: five servers seated around it and their messages crossing
// it. Three layers sit on top of each other:
//
//   an SVG with the table itself, which only changes when it is cut or healed,
//   one canvas with the messages, redrawn every frame,
//   five real buttons, one per server, so they work with a keyboard and a
//   screen reader like any other button.

import { SERVERS, MAJORITY, seat, planCuts, splitByLine, clipTable, flip, toPath } from './geometry.js';
import { $, make, setAttr, setText, toast } from './dom.js';

const SVG = 'http://www.w3.org/2000/svg';
const SPLIT_MS = 480;
const DEATH_MS = 750;
const DRAG_START_PX = 12;

const ROLE_NAMES = {
  leader: 'Leader',
  follower: 'Follower',
  candidate: 'Candidate',
  // A pre-vote asks "would you vote for me?" before a real election is called.
  precandidate: 'Pre-vote',
};

// The shape says what a message is about. The answer to a message is the same
// shape drawn hollow.
const MESSAGE_LOOK = {
  Heartbeat: { shape: 'dot', color: 'beat' },
  HeartbeatResp: { shape: 'dot', color: 'beat', hollow: true },
  Append: { shape: 'square', color: 'entry' },
  AppendResp: { shape: 'square', color: 'entry', hollow: true },
  Snapshot: { shape: 'stack', color: 'entry' },
  Vote: { shape: 'diamond', color: 'vote' },
  VoteResp: { shape: 'diamond', color: 'vote', hollow: true },
  PreVote: { shape: 'diamond', color: 'vote' },
  PreVoteResp: { shape: 'diamond', color: 'vote', hollow: true },
};

export class Stage {
  constructor({ onServer, onCut }) {
    this.root = $('stage');
    this.svg = $('table');
    this.canvas = $('traffic');
    this.context = this.canvas.getContext('2d');
    this.centre = $('agreed');
    this.onCut = onCut;

    this.state = null;
    this.cuts = [];
    this.side = new Set();
    this.sideKey = '';
    this.drawnLine = null;
    this.preview = null;
    this.drag = null;
    this.split = 0;
    this.splitFrom = 0;
    this.splitTo = 0;
    this.splitStart = 0;
    this.deaths = [];
    this.dead = new Set();
    this.killedOnce = false;

    this.reducedMotion = matchMedia('(prefers-reduced-motion: reduce)');
    this.verb = matchMedia('(pointer: coarse)').matches ? 'Tap' : 'Click';

    this.cards = SERVERS.map((id) => this.buildCard(id, onServer));
    this.pieces = [];
    this.readColours();
    this.buildPieces();
    this.listenForCuts();

    matchMedia('(prefers-color-scheme: dark)').addEventListener('change', () => this.readColours());
    new ResizeObserver(() => this.resize()).observe(this.root);
    this.resize();
  }

  // ---- Building -----------------------------------------------------------

  buildCard(id, onServer) {
    const button = make('button', 'card');
    button.type = 'button';
    button.dataset.seat = id;
    button.setAttribute('aria-label', `Server ${id}, not started`);
    const parts = {
      number: make('span', 'card-number', id),
      role: make('span', 'card-role', ' '),
      term: make('span', 'card-term', ' '),
      log: make('span', 'card-log', ' '),
      hint: make('span', 'card-hint', ''),
    };
    button.append(...Object.values(parts));
    button.addEventListener('click', () => onServer(id));
    $('servers').append(button);
    return { id, button, ...parts };
  }

  // One group of shapes per piece of the table: the whole table, or the parts
  // that remain after a cut.
  buildPieces() {
    const cutOff = this.cuts.flatMap((cut) => cut.servers);
    const pieces = [{
      servers: SERVERS.filter((id) => !cutOff.includes(id)),
      lines: this.cuts,
      // With a single cut both halves move apart. With two cuts the large
      // middle piece stays put and the small ones move away from it.
      shift: this.cuts.length === 1 ? { x: -this.cuts[0].nx, y: -this.cuts[0].ny } : { x: 0, y: 0 },
    }];
    for (const cut of this.cuts) {
      pieces.push({ servers: cut.servers, lines: [flip(cut)], shift: { x: cut.nx, y: cut.ny } });
    }
    const holder = $('pieces');
    holder.replaceChildren();
    for (const piece of pieces) {
      piece.group = document.createElementNS(SVG, 'g');
      for (const name of ['edge', 'felt', 'felt-off']) {
        const path = document.createElementNS(SVG, 'path');
        path.setAttribute('class', name);
        piece.group.append(path);
      }
      holder.append(piece.group);
    }
    this.pieces = pieces;
    this.pieceOf = new Map(pieces.flatMap((piece) => piece.servers.map((id) => [id, piece])));
    this.shapePieces();
    this.tonePieces();
  }

  shapePieces() {
    if (!this.radius) return;
    for (const piece of this.pieces) {
      const path = toPath(clipTable(piece.lines), this.radius);
      for (const element of piece.group.children) element.setAttribute('d', path);
    }
  }

  readColours() {
    const style = getComputedStyle(document.documentElement);
    const read = (name) => style.getPropertyValue(name).trim();
    this.colours = {
      beat: read('--msg-beat'), entry: read('--msg-entry'), vote: read('--msg-vote'),
      lane: read('--lane'), laneStrong: read('--lane-strong'), felt: read('--felt'), feltOff: read('--felt-off'),
      onEntry: read('--on-entry'), lost: read('--msg-lost'), knife: read('--ink'), halo: read('--room'),
    };
    this.dirty = true;
  }

  resize() {
    const { clientWidth: width, clientHeight: height } = this.root;
    if (!width || !height) return;
    const card = this.cards[0].button;
    const cardWidth = card.offsetWidth;
    const cardHeight = card.offsetHeight;

    // The largest table that fits together with its seats and with the room
    // needed to pull the halves apart.
    const margin = 12;
    const byWidth = (width - cardWidth - 2 * margin) / (2 * seat(2).x);
    const byHeight = Math.min((height - cardHeight / 2 - 2 * margin) / 2, (height - cardHeight - 2 * margin) / (1 + seat(3).y));
    this.radius = Math.max(60, Math.min(byWidth, byHeight));
    this.gap = Math.max(14, this.radius * 0.1);
    const used = this.radius + cardHeight / 2 + Math.max(this.radius, this.radius * seat(3).y + cardHeight / 2);
    this.centreX = width / 2;
    this.centreY = (height - used) / 2 + cardHeight / 2 + this.radius;
    this.halfCard = { x: cardWidth / 2, y: cardHeight / 2 };
    this.unit = Math.min(10, Math.max(5.5, this.radius / 23));

    const ratio = Math.min(2, devicePixelRatio || 1);
    this.canvas.width = Math.round(width * ratio);
    this.canvas.height = Math.round(height * ratio);
    this.ratio = ratio;
    this.width = width;
    this.height = height;

    this.svg.setAttribute('viewBox', `${-this.centreX} ${-this.centreY} ${width} ${height}`);
    const pie = $('loading-pie');
    pie.setAttribute('r', this.radius / 2);
    pie.setAttribute('stroke-width', this.radius);
    this.shapePieces();
    this.place();
    this.dirty = true;
  }

  // ---- State --------------------------------------------------------------

  showLoading(fraction) {
    this.root.dataset.loading = fraction === null ? 'unknown' : 'known';
    if (fraction !== null) $('loading-pie').setAttribute('stroke-dasharray', `${fraction * 100} 100`);
  }

  doneLoading() {
    delete this.root.dataset.loading;
  }

  // Called when a different cluster is loaded, so old message ids mean nothing.
  reset() {
    this.dead.clear();
    this.deaths = [];
    this.drawnLine = null;
  }

  update(state) {
    this.state = state;
    this.dirty = true;
    const side = state.side.length === SERVERS.length ? [] : state.side;
    if (side.join() !== this.sideKey) this.changeCut(side);
    for (const card of this.cards) this.updateCard(card, state.nodes[card.id - 1], state);
    this.tonePieces();
    setText($('agreed-count'), state.confirmed.toLocaleString('en'));
    setText($('agreed-label'), state.confirmed === 1 ? 'write confirmed' : 'writes confirmed');

    // Forget messages that have left the list, so the set cannot grow forever.
    if (this.dead.size > 200) {
      const live = new Set(state.messages.map((m) => m.id));
      for (const id of this.dead) if (!live.has(id)) this.dead.delete(id);
    }
  }

  updateCard({ button, role, term, log, hint, id }, node, state) {
    const isLeader = node.up && node.role === 'leader';
    // A leader that was cut off may not know yet that it has been replaced.
    const replaced = isLeader && state.leader > 0 && state.leader !== id;
    const roleName = !node.up ? 'Down' : replaced ? 'Ex-leader' : ROLE_NAMES[node.role];
    setAttr(button, 'data-role', node.up ? node.role : 'down');
    setAttr(button, 'data-working', id === state.leader);
    setText(role, roleName);
    setText(term, `term ${node.term}`);
    // Long numbers need the whole line, short ones leave room for the word.
    const position = node.commit === node.last ? `${node.last}` : `${node.commit}/${node.last}`;
    setText(log, position.length > 7 ? position : `log ${position}`);

    const invite = isLeader && id === state.leader && !this.killedOnce && !state.replay.active;
    setAttr(button, 'data-invite', invite);
    setText(hint, invite ? `${this.verb} to kill` : node.up ? 'Kill' : 'Restart');

    // The label is not rewritten for every new log entry while the button has
    // focus, because some screen readers would read each change out loud.
    const status = node.up ? `${roleName.toLowerCase()}, term ${node.term}` : 'down';
    const action = node.up ? 'Press to kill it.' : 'Press to restart it.';
    if (button.dataset.status !== status || document.activeElement !== button) {
      button.dataset.status = status;
      setAttr(button, 'aria-label', `Server ${id}, ${status}, ${node.commit} of ${node.last} log entries confirmed. ${action}`);
    }
  }

  // A part of the table keeps its colour only while three running servers can
  // still reach each other there.
  tonePieces() {
    if (!this.state) return;
    const upOn = (far) => this.state.nodes.filter((n) => n.up && this.side.has(n.id) === far).length;
    for (const piece of this.pieces) {
      piece.working = upOn(this.side.has(piece.servers[0])) >= MAJORITY;
      setAttr(piece.group, 'data-working', piece.working);
    }
  }

  changeCut(side) {
    this.sideKey = side.join();
    if (side.length) {
      this.side = new Set(side);
      this.cuts = planCuts(side, this.drawnLine);
      this.split = 0;
      this.buildPieces();
      this.animateSplit(1);
    } else {
      // The pieces slide back together first and are joined afterwards.
      this.side = new Set();
      this.drawnLine = null;
      this.animateSplit(0);
    }
  }

  animateSplit(target) {
    this.splitFrom = this.split;
    this.splitTo = target;
    this.splitStart = performance.now();
  }

  // Shows where the cut would go while the visitor picks sides with buttons.
  showPreview(side) {
    this.preview = side && side.length && side.length < SERVERS.length ? planCuts(side) : null;
    this.root.dataset.cutting = side ? 'true' : 'false';
    this.dirty = true;
  }

  // ---- Positions ----------------------------------------------------------

  shiftOf(piece) {
    const amount = (this.split * this.gap) / 2;
    return { x: piece.shift.x * amount, y: piece.shift.y * amount };
  }

  positionOf(id) {
    const shift = this.shiftOf(this.pieceOf.get(id));
    const { x, y } = seat(id);
    return { x: x * this.radius + shift.x, y: y * this.radius + shift.y };
  }

  // Moves the buttons, the pieces and the number in the middle.
  place() {
    if (!this.radius) return;
    for (const { id, button } of this.cards) {
      const p = this.positionOf(id);
      button.style.transform = `translate(${(this.centreX + p.x - this.halfCard.x).toFixed(1)}px, ${(this.centreY + p.y - this.halfCard.y).toFixed(1)}px)`;
    }
    for (const piece of this.pieces) {
      const shift = this.shiftOf(piece);
      piece.group.setAttribute('transform', `translate(${shift.x.toFixed(1)} ${shift.y.toFixed(1)})`);
    }
    // The count belongs to the larger piece, so it steps aside for the cut.
    let x = 0;
    let y = 0;
    const reach = this.centre.offsetWidth / 2 + this.gap * 1.6;
    for (const cut of this.cuts) {
      const push = Math.max(0, reach - cut.d * this.radius) * this.split;
      x -= cut.nx * push;
      y -= cut.ny * push;
    }
    this.centre.style.transform = `translate(${(this.centreX + x).toFixed(1)}px, ${(this.centreY + y).toFixed(1)}px) translate(-50%, -50%)`;
  }

  // ---- Cutting by hand ----------------------------------------------------

  listenForCuts() {
    const { root } = this;
    const toTable = (event) => {
      const box = root.getBoundingClientRect();
      return {
        x: (event.clientX - box.left - this.centreX) / this.radius,
        y: (event.clientY - box.top - this.centreY) / this.radius,
      };
    };
    root.addEventListener('pointerdown', (event) => {
      if (event.button !== 0 || !this.state) return;
      this.drag = { from: toTable(event), to: null, startX: event.clientX, startY: event.clientY };
    });
    root.addEventListener('pointermove', (event) => {
      if (!this.drag) return;
      // The button may have been released outside of the window.
      if (event.buttons === 0) {
        this.drag = null;
        this.dirty = true;
        return;
      }
      const moved = Math.hypot(event.clientX - this.drag.startX, event.clientY - this.drag.startY);
      if (!this.drag.to && moved < DRAG_START_PX) return;
      // Capturing the pointer also keeps a server from being clicked when the
      // line starts or ends on top of it.
      if (!this.drag.to) root.setPointerCapture(event.pointerId);
      this.drag.to = toTable(event);
      this.dirty = true;
    });
    root.addEventListener('pointerup', () => {
      const { drag } = this;
      this.drag = null;
      this.dirty = true;
      if (!drag || !drag.to) return;
      const length = Math.hypot(drag.to.x - drag.from.x, drag.to.y - drag.from.y);
      const { line, side } = splitByLine(drag.from, drag.to);
      if (length < 0.4 || side.length === 0 || side.length === SERVERS.length) {
        toast('Draw the line between the servers to separate them.');
        return;
      }
      this.drawnLine = line;
      this.onCut(side);
    });
    // The browser takes the gesture over when it turns out to be a scroll.
    root.addEventListener('pointercancel', () => { this.drag = null; this.dirty = true; });
  }

  // ---- Drawing ------------------------------------------------------------

  // Draws one frame. Returns true while something still needs to move even if
  // the simulation is paused.
  draw(now, time) {
    if (this.split !== this.splitTo) {
      const t = this.reducedMotion.matches ? 1 : Math.min(1, (now - this.splitStart) / SPLIT_MS);
      const eased = 1 - (1 - t) ** 3;
      this.split = t === 1 ? this.splitTo : this.splitFrom + (this.splitTo - this.splitFrom) * eased;
      if (this.split === 0 && this.cuts.length) {
        this.cuts = [];
        this.buildPieces();
      }
      this.place();
      this.dirty = true;
    }

    this.dirty = false;
    const { context: c } = this;
    c.setTransform(this.ratio, 0, 0, this.ratio, 0, 0);
    c.clearRect(0, 0, this.width, this.height);
    if (!this.state) return false;
    c.translate(this.centreX, this.centreY);

    this.drawLanes(c);
    for (const message of this.state.messages) this.drawMessage(c, message, now, time);
    this.drawDeaths(c, now);
    this.drawKnife(c);
    return this.split !== this.splitTo || this.deaths.length > 0 || this.drag !== null;
  }

  drawLanes(c) {
    const { nodes, leader } = this.state;
    c.lineCap = 'round';
    for (let a = 1; a <= 5; a++) {
      for (let b = a + 1; b <= 5; b++) {
        if (!nodes[a - 1].up || !nodes[b - 1].up) continue;
        const from = this.positionOf(a);
        const to = this.positionOf(b);
        const strong = a === leader || b === leader;
        c.strokeStyle = strong ? this.colours.laneStrong : this.colours.lane;
        c.lineWidth = strong ? 2 : 1.25;
        c.beginPath();
        if (this.separated(a, b)) {
          // A cut lane ends in a stop on each side of the gap.
          this.stub(c, a, b, from, to);
          this.stub(c, b, a, to, from);
        } else {
          c.moveTo(from.x, from.y);
          c.lineTo(to.x, to.y);
        }
        c.stroke();
      }
    }
  }

  stub(c, a, b, from, to) {
    const t = this.edgeFraction(a, b, from, to);
    const x = from.x + (to.x - from.x) * t;
    const y = from.y + (to.y - from.y) * t;
    c.moveTo(from.x, from.y);
    c.lineTo(x, y);
  }

  separated(a, b) {
    return this.cuts.length > 0 && this.side.size > 0 && this.side.has(a) !== this.side.has(b);
  }

  // How far along the way from a to b the sender's piece of the table ends.
  edgeFraction(a, b, from, to) {
    const owner = this.cuts.find((cut) => cut.servers.includes(a)) || this.cuts.find((cut) => cut.servers.includes(b));
    const shift = this.shiftOf(this.pieceOf.get(a));
    const edge = owner.d * this.radius + owner.nx * shift.x + owner.ny * shift.y;
    const start = owner.nx * from.x + owner.ny * from.y;
    const end = owner.nx * to.x + owner.ny * to.y;
    return Math.min(1, Math.max(0, (edge - start) / (end - start)));
  }

  drawMessage(c, message, now, time) {
    if (this.dead.has(message.id)) return;
    const progress = (time - message.sent) / (message.due - message.sent);
    if (progress < 0) return;

    const a = this.positionOf(message.from);
    const b = this.positionOf(message.to);
    const length = Math.hypot(b.x - a.x, b.y - a.y);
    const ux = (b.x - a.x) / length;
    const uy = (b.y - a.y) / length;

    // Traffic keeps to its own side of the lane, so that messages going in
    // opposite directions do not cover each other.
    const lane = this.unit * 0.85;
    const from = { x: a.x - uy * lane, y: a.y + ux * lane };
    const to = { x: b.x - uy * lane, y: b.y + ux * lane };

    // The visible trip runs from the edge of one card to the edge of the next.
    const hidden = Math.min(this.halfCard.x / Math.abs(ux || 1e-6), this.halfCard.y / Math.abs(uy || 1e-6));
    const first = Math.min(0.45, hidden / length);
    const span = 1 - 2 * first;

    // Where a doomed message ends: at the cut, or wherever the network lost it.
    let stop = 1;
    if (message.lost > 0) {
      stop = this.separated(message.from, message.to)
        ? (this.edgeFraction(message.from, message.to, from, to) - first) / span - this.unit / length
        : Math.min(0.9, message.lost);
      stop = Math.min(1, Math.max(0.04, stop));
    }

    const at = (t) => ({ x: from.x + (to.x - from.x) * (first + span * t), y: from.y + (to.y - from.y) * (first + span * t) });
    const look = MESSAGE_LOOK[message.type] || MESSAGE_LOOK.Heartbeat;

    if (message.lost > 0 && progress >= stop) {
      this.dead.add(message.id);
      this.deaths.push({ ...at(stop), at: now });
      return;
    }

    if (this.reducedMotion.matches) {
      // Without motion, each message in flight is a line along its route.
      const start = at(0);
      const end = at(stop);
      c.strokeStyle = this.colours[look.color];
      c.lineWidth = 2;
      c.beginPath();
      c.moveTo(start.x, start.y);
      c.lineTo(end.x, end.y);
      c.stroke();
      this.drawShape(c, look, at(stop * 0.6), message);
      return;
    }
    this.drawShape(c, look, at(Math.min(1, progress)), message);
  }

  drawShape(c, look, { x, y }, message) {
    const u = this.unit;
    const colour = this.colours[look.color];
    c.beginPath();
    if (look.shape === 'dot') {
      c.arc(x, y, u * (look.hollow ? 0.5 : 0.6), 0, Math.PI * 2);
    } else if (look.shape === 'square') {
      const half = u * (look.hollow ? 0.62 : 0.85);
      c.rect(x - half, y - half, half * 2, half * 2);
    } else if (look.shape === 'stack') {
      for (const row of [-1, 0, 1]) c.rect(x - u * 1.2, y + row * u * 0.8 - u * 0.3, u * 2.4, u * 0.6);
    } else {
      const half = u * (look.hollow ? 0.85 : 1.15);
      c.moveTo(x, y - half);
      c.lineTo(x + half, y);
      c.lineTo(x, y + half);
      c.lineTo(x - half, y);
      c.closePath();
    }
    if (look.hollow) {
      // Fill with the table colour so that lanes do not show through.
      c.fillStyle = this.pieceOf.get(message.from).working ? this.colours.felt : this.colours.feltOff;
      c.fill();
      c.strokeStyle = colour;
      c.lineWidth = u * 0.32;
      c.stroke();
    } else {
      c.fillStyle = colour;
      c.fill();
    }
    if (message.no) {
      // A refusal carries a bar across it.
      c.strokeStyle = colour;
      c.lineWidth = u * 0.32;
      c.beginPath();
      c.moveTo(x - u * 1.25, y + u * 1.25);
      c.lineTo(x + u * 1.25, y - u * 1.25);
      c.stroke();
    }
    if (look.shape === 'square' && !look.hollow && message.n > 1 && u > 6) {
      c.fillStyle = this.colours.onEntry;
      c.font = `600 ${Math.round(u * 1.45)}px "Fira Sans", sans-serif`;
      c.textAlign = 'center';
      c.textBaseline = 'middle';
      c.fillText(message.n > 9 ? '+' : message.n, x, y + u * 0.08);
    }
  }

  // A lost message leaves a cross that fades where it died.
  drawDeaths(c, now) {
    this.deaths = this.deaths.filter((death) => now - death.at < DEATH_MS);
    c.strokeStyle = this.colours.lost;
    c.lineWidth = Math.max(2, this.unit * 0.36);
    for (const death of this.deaths) {
      const age = (now - death.at) / DEATH_MS;
      const size = this.unit * (this.reducedMotion.matches ? 0.8 : 0.6 + age * 0.4);
      c.globalAlpha = this.reducedMotion.matches ? 1 : Math.min(1, 2 - age * 2);
      c.beginPath();
      c.moveTo(death.x - size, death.y - size);
      c.lineTo(death.x + size, death.y + size);
      c.moveTo(death.x + size, death.y - size);
      c.lineTo(death.x - size, death.y + size);
      c.stroke();
    }
    c.globalAlpha = 1;
  }

  // The line being drawn, or the line that the chosen sides would lead to.
  drawKnife(c) {
    const segments = [];
    if (this.drag && this.drag.to) {
      segments.push([this.drag.from, this.drag.to]);
    } else if (this.preview) {
      for (const { nx, ny, d } of this.preview) {
        const reach = Math.sqrt(1 - d * d) + 0.08;
        segments.push([
          { x: nx * d - ny * reach, y: ny * d + nx * reach },
          { x: nx * d + ny * reach, y: ny * d - nx * reach },
        ]);
      }
    }
    for (const [from, to] of segments) {
      const line = () => {
        c.beginPath();
        c.moveTo(from.x * this.radius, from.y * this.radius);
        c.lineTo(to.x * this.radius, to.y * this.radius);
        c.stroke();
      };
      c.setLineDash([]);
      c.strokeStyle = this.colours.halo;
      c.lineWidth = 6;
      line();
      c.setLineDash([9, 7]);
      c.strokeStyle = this.colours.knife;
      c.lineWidth = 2.5;
      line();
      c.setLineDash([]);
    }
  }
}
