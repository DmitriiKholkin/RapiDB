// A double click belongs to the dialog or menu (or the page behind them) where
// its first press was. When that press closes or opens a dialog, the second one
// lands on whatever is there now: a grid cell, which would open, or a confirm
// button the user has not seen. The browser still counts it as the same click
// series (event.detail > 1), so no timing is needed: drop presses that continue
// a series on another surface. A new series starts with detail 1.
// Imported for its side effect by useDialogFocusTrap, which every dialog uses.
const SURFACE = '[role="dialog"], [role="menu"]';

let seriesSurface: Element | null = null;

function keepSeriesOnItsSurface(event: MouseEvent) {
  const surface =
    event.target instanceof Element ? event.target.closest(SURFACE) : null;
  if (event.detail <= 1) {
    if (event.type === "mousedown") seriesSurface = surface;
  } else if (surface !== seriesSurface) {
    event.preventDefault();
    event.stopImmediatePropagation();
  }
}

for (const type of ["mousedown", "click", "dblclick"] as const) {
  window.addEventListener(type, keepSeriesOnItsSurface, true);
}
