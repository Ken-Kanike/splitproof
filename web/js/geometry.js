// Pure geometry for the round table. Everything here works in "table units":
// the centre of the table is (0, 0), its radius is 1, and y grows downwards.
// Keeping this free of the DOM makes it easy to reason about and to test.

export const SERVERS = [1, 2, 3, 4, 5];
export const MAJORITY = 3;

// Server 1 sits at the top and the others follow clockwise.
const SEATS = SERVERS.map((id) => {
  const angle = ((id - 1) * 72 - 90) * (Math.PI / 180);
  return { x: Math.cos(angle), y: Math.sin(angle) };
});

export function seat(id) {
  return SEATS[id - 1];
}

const dot = (line, point) => line.nx * point.x + line.ny * point.y;

// Splits a set of servers into groups of neighbours around the table.
// Servers 5 and 1 are neighbours, so the walk starts right after a gap.
function neighbourGroups(ids) {
  const inside = new Set(ids);
  const firstGap = SERVERS.find((id) => !inside.has(id));
  const groups = [];
  let group = null;
  for (let step = 1; step <= SERVERS.length; step++) {
    const id = ((firstGap - 1 + step) % SERVERS.length) + 1;
    if (!inside.has(id)) {
      group = null;
    } else if (group) {
      group.push(id);
    } else {
      group = [id];
      groups.push(group);
    }
  }
  return groups;
}

// The range of offsets at which a line with this direction separates the group
// from everybody else.
function gapBetween(line, group) {
  const inner = Math.min(...group.map((id) => dot(line, seat(id))));
  const outer = Math.max(...SERVERS.filter((id) => !group.includes(id)).map((id) => dot(line, seat(id))));
  return { inner, outer };
}

// Turns "these servers are on one side" into straight cuts through the table.
// The smaller side is always the part that comes off, so the larger side stays
// in one piece. When the smaller side is two servers that do not sit next to
// each other, it takes two cuts to separate them.
//
// A cut is { nx, ny, d, servers }: the part where nx*x + ny*y > d comes off.
// If the visitor drew a line that makes the same split, their line is used.
export function planCuts(side, drawnLine) {
  const rest = SERVERS.filter((id) => !side.includes(id));
  const smaller = side.length < rest.length ? side : rest;
  if (smaller.length === 0) return [];

  const groups = neighbourGroups(smaller);
  return groups.map((group) => {
    const sum = group.reduce((acc, id) => ({ x: acc.x + seat(id).x, y: acc.y + seat(id).y }), { x: 0, y: 0 });
    const length = Math.hypot(sum.x, sum.y);
    const straight = { nx: sum.x / length, ny: sum.y / length };
    const { inner, outer } = gapBetween(straight, group);
    let line = { ...straight, d: (inner + outer) / 2 };

    if (drawnLine && groups.length === 1) {
      for (const candidate of [drawnLine, { nx: -drawnLine.nx, ny: -drawnLine.ny, d: -drawnLine.d }]) {
        const gap = gapBetween(candidate, group);
        if (gap.inner > gap.outer) {
          // Keep the cut clear of the servers themselves, however close to
          // one of them the visitor drew it.
          const margin = Math.min(0.24, (gap.inner - gap.outer) / 2);
          line = { ...candidate, d: Math.min(gap.inner - margin, Math.max(gap.outer + margin, candidate.d)) };
        }
      }
    }
    return { ...line, servers: group };
  });
}

// Which servers lie beyond a line drawn through two points.
export function splitByLine(a, b) {
  const length = Math.hypot(b.x - a.x, b.y - a.y);
  const line = { nx: (b.y - a.y) / length, ny: -(b.x - a.x) / length };
  line.d = dot(line, a);
  return { line, side: SERVERS.filter((id) => dot(line, seat(id)) > line.d) };
}

const RIM = Array.from({ length: 120 }, (_, i) => {
  const angle = (i / 120) * Math.PI * 2;
  return { x: Math.cos(angle), y: Math.sin(angle) };
});

// The outline of the part of the table that lies on the kept side of every
// line. This is Sutherland-Hodgman clipping: walk around the outline, drop the
// points beyond the line and add a point wherever an edge crosses it.
export function clipTable(lines) {
  let outline = RIM;
  for (const line of lines) {
    const next = [];
    outline.forEach((point, i) => {
      const previous = outline[(i + outline.length - 1) % outline.length];
      const here = dot(line, point) - line.d;
      const before = dot(line, previous) - line.d;
      if ((here > 0) !== (before > 0)) {
        const t = before / (before - here);
        next.push({ x: previous.x + (point.x - previous.x) * t, y: previous.y + (point.y - previous.y) * t });
      }
      if (here <= 0) next.push(point);
    });
    outline = next;
  }
  return outline;
}

export const flip = (line) => ({ nx: -line.nx, ny: -line.ny, d: -line.d });

export function toPath(outline, radius) {
  return `M${outline.map((p) => `${(p.x * radius).toFixed(1)} ${(p.y * radius).toFixed(1)}`).join('L')}Z`;
}
