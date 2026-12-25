// The five copies of the log, lined up so that the same entry is in the same
// column on every server. Agreement is then something you can see: a column
// that is filled in on three rows can never be lost.

import { SERVERS } from './geometry.js';
import { $, make, setAttr, setText } from './dom.js';

const LABEL_WIDTH = 78;
const CELL_WIDTH = 66;
// Entries without a key. A new leader opens its term with an empty entry.
const FALLBACK_TEXT = { noop: 'start', session: 'client' };

export class Logs {
  constructor() {
    this.table = $('log-table');
    this.columns = 0;
    this.start = 0;
    this.state = null;
    new ResizeObserver(() => this.resize()).observe($('logs'));
    this.resize();
  }

  resize() {
    const width = $('logs').clientWidth;
    const columns = Math.min(10, Math.max(4, Math.floor((width - LABEL_WIDTH) / CELL_WIDTH)));
    if (columns === this.columns) return;
    this.columns = columns;
    this.build();
    if (this.state) this.update(this.state);
  }

  build() {
    const headRow = make('tr');
    const corner = make('th', 'log-corner', 'Entry');
    corner.scope = 'col';
    headRow.append(corner);
    this.heads = Array.from({ length: this.columns }, () => {
      const cell = make('th', 'log-index', ' ');
      cell.scope = 'col';
      headRow.append(cell);
      return cell;
    });

    this.rows = SERVERS.map((id) => {
      const row = make('tr');
      const label = make('th', 'log-label');
      label.scope = 'row';
      const name = make('span', 'log-name', `Server ${id}`);
      const note = make('span', 'log-note', '');
      label.append(name, note);
      row.append(label);
      const cells = Array.from({ length: this.columns }, () => {
        const cell = make('td', 'log-cell');
        const text = make('span', 'log-text');
        const term = make('span', 'log-term');
        cell.append(text, term);
        row.append(cell);
        return { cell, text, term, shown: '' };
      });
      return { row, note, cells };
    });

    const head = make('thead');
    head.append(headRow);
    const body = make('tbody');
    body.append(...this.rows.map(({ row }) => row));
    this.table.querySelector('thead')?.remove();
    this.table.querySelector('tbody')?.remove();
    this.table.append(head, body);
  }

  update(state) {
    this.state = state;
    const newest = Math.max(...state.nodes.map((n) => n.last));
    const start = Math.max(1, newest - this.columns + 1);

    this.heads.forEach((head, column) => setText(head, start + column));
    const newestTerm = Math.max(...state.nodes.flatMap((n) => n.log.slice(-1).map((entry) => entry.t)), 0);
    setAttr($('tone-key'), 'data-tone', newestTerm % 3);

    state.nodes.forEach((node, i) => {
      const { row, note, cells } = this.rows[i];
      const behind = newest - node.last;
      setAttr(row, 'data-up', node.up);
      setText(note, !node.up ? 'down' : behind > 1 ? `${behind.toLocaleString('en')} behind`
        : node.role === 'leader' && node.id === state.leader ? 'leader' : '');

      const oldest = node.log.length ? node.log[0].i : node.last + 1;
      cells.forEach((slot, column) => {
        const index = start + column;
        const entry = index >= oldest && index <= node.last ? node.log[index - oldest] : null;
        // Entries that this server has, but that are too old to be sent along.
        const old = !entry && index <= node.last;
        this.fill(slot, index, entry, old);
      });
    });
  }

  // Writes to a cell only when what it shows has changed.
  fill(slot, index, entry, old) {
    const key = entry ? `${index} ${entry.t} ${entry.c} ${entry.s}` : `${index} ${old}`;
    if (slot.shown === key) return;
    slot.shown = key;
    const { cell, text, term } = slot;
    if (!entry) {
      setAttr(cell, 'data-kind', old ? 'old' : 'none');
      setText(text, '');
      setText(term, '');
      cell.removeAttribute('title');
      return;
    }
    const content = entry.s || FALLBACK_TEXT[entry.k] || entry.k;
    setAttr(cell, 'data-kind', entry.c ? 'confirmed' : 'waiting');
    setAttr(cell, 'data-tone', entry.t % 3);
    // There is no room for the word "delete", so the key is struck through.
    setAttr(cell, 'data-deletes', entry.k === 'delete');
    setText(text, entry.k === 'delete' ? content.replace(/^del(ete)? /, '') : content);
    setText(term, entry.t);
    cell.title = `Entry ${index}, term ${entry.t}: ${content} (${entry.c ? 'confirmed' : 'not confirmed yet'})`;
  }
}
