// Small helpers for touching the page as little as possible.
//
// All text that comes from a visitor or from a shared link goes through
// setText, which uses textContent. Nothing in this project builds HTML from
// data, so a link cannot inject markup.

export const $ = (id) => document.getElementById(id);

// Writing the same text again would still cost a layout, so skip it.
export function setText(element, text) {
  const value = String(text);
  if (element.textContent !== value) element.textContent = value;
}

export function setAttr(element, name, value) {
  const text = String(value);
  if (element.getAttribute(name) !== text) element.setAttribute(name, text);
}

// Buttons that cannot be used right now stay focusable, so keyboard users do
// not lose their place when the cluster changes under them.
export function setEnabled(button, enabled) {
  setAttr(button, 'aria-disabled', !enabled);
}

export function make(tag, className, text) {
  const element = document.createElement(tag);
  if (className) element.className = className;
  if (text !== undefined) element.textContent = text;
  return element;
}

export const plural = (count, one, many = `${one}s`) => `${count.toLocaleString('en')} ${count === 1 ? one : many}`;

// 83456 -> "1:23.4"
export function clock(ms, withTenths = true) {
  const tenths = Math.floor(ms / 100);
  const minutes = Math.floor(tenths / 600);
  const seconds = String(Math.floor((tenths % 600) / 10)).padStart(2, '0');
  return withTenths ? `${minutes}:${seconds}.${tenths % 10}` : `${minutes}:${seconds}`;
}

let toastTimer = 0;

export function toast(message) {
  const box = $('toast');
  box.textContent = message;
  box.dataset.shown = 'true';
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => { box.dataset.shown = 'false'; }, 4500);
}

// Polite live regions. Messages are held back for a moment, so that a burst of
// changes is read out as its final result only. The checker has a region of
// its own, so that its news cannot be replaced by something less important.
const announcements = {};

export function announce(message, region = 'announcer') {
  clearTimeout(announcements[region]);
  announcements[region] = setTimeout(() => setText($(region), message), 700);
}
