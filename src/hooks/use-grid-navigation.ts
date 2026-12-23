import * as React from "react";

export type GridPosition = { row: number; column: number };

const PAGE_ROWS = 10;

/** Where a key press moves the focus in a grid, or `null` when the key does not move it. Row 0 is the header. */
export function nextGridPosition(
  { row, column }: GridPosition,
  { key, ctrlKey }: { key: string; ctrlKey: boolean },
  { rows, columns }: { rows: number; columns: number },
): GridPosition | null {
  const lastRow = rows - 1;
  const lastColumn = columns - 1;
  const moves: Record<string, GridPosition> = {
    ArrowUp: { row: row - 1, column },
    ArrowDown: { row: row + 1, column },
    ArrowLeft: { row, column: column - 1 },
    ArrowRight: { row, column: column + 1 },
    PageUp: { row: row - PAGE_ROWS, column },
    PageDown: { row: row + PAGE_ROWS, column },
    Home: { row: ctrlKey ? 0 : row, column: 0 },
    End: { row: ctrlKey ? lastRow : row, column: lastColumn },
  };
  if (!Object.hasOwn(moves, key) || (ctrlKey && key !== "Home" && key !== "End")) {
    return null;
  }

  return {
    row: Math.min(Math.max(moves[key].row, 0), lastRow),
    column: Math.min(Math.max(moves[key].column, 0), lastColumn),
  };
}

/**
 * Makes a table whose cells each hold one button a single Tab stop, with the arrow keys moving between its cells.
 * The cells come from column definitions, so their buttons get their `tabindex` here and not where they render.
 */
export function useGridNavigation(enabled: boolean) {
  const ref = React.useRef<HTMLTableElement>(null);
  const active = React.useRef<GridPosition>({ row: 1, column: 0 });

  React.useEffect(() => {
    if (enabled) {
      setTabStop(ref.current, active.current);
    }
  });

  if (!enabled) {
    return {};
  }

  return {
    ref,
    onFocus: (event: React.FocusEvent<HTMLTableElement>) => {
      const position = positionOf(event.currentTarget, event.target);
      if (position !== null) {
        active.current = position;
        setTabStop(event.currentTarget, position);
      }
    },
    // The capture phase comes before the header menus, which open on the down arrow.
    onKeyDownCapture: (event: React.KeyboardEvent<HTMLTableElement>) => {
      const table = event.currentTarget;
      const position = positionOf(table, event.target);
      if (position === null || event.altKey || event.shiftKey) {
        return;
      }
      const next = nextGridPosition(
        position,
        { key: event.key, ctrlKey: event.ctrlKey || event.metaKey },
        { rows: table.rows.length, columns: table.rows[0].cells.length },
      );
      if (next === null) {
        return;
      }
      event.preventDefault();
      event.stopPropagation();
      buttonAt(table, next)?.focus();
    },
  };
}

function buttonAt(table: HTMLTableElement, { row, column }: GridPosition) {
  return table.rows[row]?.cells[column]?.querySelector("button") ?? null;
}

function positionOf(table: HTMLTableElement, target: EventTarget): GridPosition | null {
  // Events from open menus reach the table through React, but their elements are elsewhere in the page.
  const cell =
    target instanceof Element && table.contains(target) ? target.closest<HTMLTableCellElement>("td, th") : null;
  const row = cell?.closest("tr");
  return cell && row ? { row: row.rowIndex, column: cell.cellIndex } : null;
}

/** Leaves one button in the Tab order: the active one, or the closest one after the rows or columns change. */
function setTabStop(table: HTMLTableElement | null, position: GridPosition) {
  if (table === null) {
    return;
  }
  const row = Math.min(position.row, table.rows.length - 1);
  const column = Math.min(position.column, (table.rows[row]?.cells.length ?? 1) - 1);
  const stop = buttonAt(table, { row, column }) ?? buttonAt(table, { row: 0, column: 0 });
  for (const button of table.querySelectorAll("button")) {
    button.tabIndex = button === stop ? 0 : -1;
  }
}
