import { useCallback, useMemo, useRef, type JSX, type KeyboardEvent, type ReactNode } from "react";
import { List, type ListImperativeAPI, type RowComponentProps } from "react-window";
import type { KafkaMessage } from "../types";
import type { FilterTarget } from "./FilterMenu";
import { FilterableField } from "./FilterableField";
import { formatBytes } from "../lib/formatBytes";
import { formatLocalTime } from "../lib/formatTimestamp";
import { useAutoFollow, type ListViewMemory } from "../lib/useAutoFollow";
import { useFreshRows } from "../lib/useFreshRows";

type OpenFilterMenu = (
  target: FilterTarget,
  position: { x: number; y: number },
  anchorId?: string,
) => void;

interface Props {
  messages: KafkaMessage[];
  selectedId: string | null;
  onSelect: (id: string) => void;
  onOpenFilterMenu: OpenFilterMenu;
  /** Stable key of the FilterTarget whose popover is currently
   *  open (parent state). The matching cell pins its filter icon
   *  visible so the popover-anchor stays obvious when the cursor
   *  drifts off the row. `null` when no popover is open. */
  activeMenuKey: string | null;
  /** Scroll position and follow latch, kept by the parent because this
   *  list is unmounted while another tab is shown. */
  viewMemory: ListViewMemory;
}

interface RowProps {
  messages: KafkaMessage[];
  selectedId: string | null;
  onSelect: (id: string) => void;
  onOpenFilterMenu: OpenFilterMenu;
  freshIds: ReadonlySet<string>;
  activeMenuKey: string | null;
}

const ROW_HEIGHT = 26;

const messageId = (m: KafkaMessage): string => m.id;

export function MessageList({
  messages,
  selectedId,
  onSelect,
  onOpenFilterMenu,
  activeMenuKey,
  viewMemory,
}: Props): JSX.Element {
  // Click-to-select must keep keyboard focus on the section (see
  // ProtoList for the rationale): under heavy traffic react-window
  // can unmount a focused row, snapping focus to <body> and breaking
  // arrow nav. Funneling focus to the section sidesteps it.
  const sectionRef = useRef<HTMLElement | null>(null);
  const focusSection = useCallback((): void => {
    sectionRef.current?.focus({ preventScroll: true });
  }, []);
  // react-window manages its own scrolling container. Driving body
  // scrollTop directly (an earlier attempt) didn't work because the
  // virtualisation host element is INSIDE .msglist__body and has its
  // own overflow. The library's imperative `scrollToRow` is the right
  // hook — `align: "auto"` is a no-op when the row is already in view.
  const listRef = useRef<ListImperativeAPI | null>(null);
  const indexOfMessage = useCallback(
    (id: string): number => messages.findIndex((m) => m.id === id),
    [messages],
  );
  const {
    listProps: autoFollowListProps,
    armUserInput,
    markOwnSelection,
  } = useAutoFollow(messages, listRef, {
    memory: viewMemory,
    rowHeight: ROW_HEIGHT,
    selectedId,
    indexOf: indexOfMessage,
  });
  const onSelectRow = useCallback(
    (id: string): void => {
      markOwnSelection(id);
      onSelect(id);
      focusSection();
    },
    [onSelect, focusSection, markOwnSelection],
  );
  const freshIds = useFreshRows(messages, messageId);
  const rowProps = useMemo<RowProps>(
    () => ({
      messages,
      selectedId,
      onSelect: onSelectRow,
      onOpenFilterMenu,
      freshIds,
      activeMenuKey,
    }),
    [messages, selectedId, onSelectRow, onOpenFilterMenu, freshIds, activeMenuKey],
  );
  const onKeyDown = useCallback(
    (event: KeyboardEvent<HTMLElement>) => {
      armUserInput();
      if (event.key !== "ArrowDown" && event.key !== "ArrowUp") {
        return;
      }
      if (messages.length === 0) {
        return;
      }
      event.preventDefault();
      const dir = event.key === "ArrowDown" ? 1 : -1;
      const cur = selectedId === null ? -1 : messages.findIndex((m) => m.id === selectedId);
      const next =
        cur < 0
          ? dir > 0
            ? 0
            : messages.length - 1
          : Math.max(0, Math.min(messages.length - 1, cur + dir));
      const nextMessage = messages[next];
      if (!nextMessage) {
        return;
      }
      markOwnSelection(nextMessage.id);
      onSelect(nextMessage.id);
      listRef.current?.scrollToRow({ index: next, align: "auto" });
    },
    [messages, selectedId, onSelect, armUserInput, markOwnSelection],
  );

  return (
    <section
      ref={sectionRef}
      className="msglist"
      aria-label="Captured messages"
      tabIndex={0}
      onKeyDown={onKeyDown}
    >
      <div className="msglist__head">
        <span
          className="msglist__col msglist__col--ts"
          title="Wall-clock time the message was captured (HH:MM:SS.µs, local timezone)."
        >
          Timestamp
        </span>
        <span className="msglist__col msglist__col--topic">topic</span>
        <span
          className="msglist__col msglist__col--paroff"
          title="Partition · Offset — the (partition, offset) pair uniquely locates the record on the topic. Filter button targets partition; for offset-only, type `envelope.offset == N` in the DSL above."
        >
          par·off
        </span>
        <span className="msglist__col msglist__col--key">key</span>
        <span className="msglist__col msglist__col--size">size</span>
      </div>
      <div className="msglist__body">
        {messages.length === 0 ? (
          <div className="msglist__empty">
            <p>No messages yet.</p>
            <p className="muted">Press Start to begin capture.</p>
          </div>
        ) : (
          <List
            className="msglist__virtual"
            listRef={listRef}
            rowComponent={MessageRow}
            rowCount={messages.length}
            rowHeight={ROW_HEIGHT}
            rowProps={rowProps}
            overscanCount={8}
            {...autoFollowListProps}
          />
        )}
      </div>
    </section>
  );
}

function MessageRow({
  ariaAttributes,
  index,
  style,
  messages,
  selectedId,
  onSelect,
  onOpenFilterMenu,
  freshIds,
  activeMenuKey,
}: RowComponentProps<RowProps>): JSX.Element | null {
  const message = messages[index];
  if (!message) {
    return null;
  }
  const isSelected = selectedId === message.id;
  const isFresh = freshIds.has(message.id);

  // Wrap the shared `<FilterableField>` in a thin closure so each
  // grid cell only needs to pass extraClass + target + children.
  const filterableCell = (
    extraClass: string,
    target: FilterTarget,
    children: ReactNode,
  ): ReactNode => (
    <FilterableField
      target={target}
      anchorId={message.id}
      activeMenuKey={activeMenuKey}
      onOpenFilterMenu={onOpenFilterMenu}
      className={`msglist__col ${extraClass}`}
    >
      {children}
    </FilterableField>
  );

  return (
    <button
      type="button"
      style={style}
      className={`msglist__row${isSelected ? " is-selected" : ""}${isFresh ? " msglist__row--fresh" : ""}`}
      onClick={() => {
        onSelect(message.id);
      }}
      title="Click to inspect — hover a cell for filter options"
      aria-posinset={ariaAttributes["aria-posinset"]}
      aria-setsize={ariaAttributes["aria-setsize"]}
      role={ariaAttributes.role}
    >
      <span className="msglist__col msglist__col--ts" title={message.timestamp}>
        {formatLocalTime(message.timestamp)}
      </span>
      {filterableCell(
        "msglist__col--topic",
        { path: "topic", literal: { kind: "string", value: message.topic } },
        message.topic,
      )}
      {filterableCell(
        "msglist__col--paroff",
        {
          path: "envelope.partition",
          literal: { kind: "number", value: String(message.partition) },
        },
        <>
          {message.partition}
          <span className="msglist__offset-suffix">·{message.offset.toLocaleString()}</span>
        </>,
      )}
      {message.key === null ? (
        <span className="msglist__col msglist__col--key">—</span>
      ) : message.keyTruncated ? (
        // The row holds a preview of the key, not the key: no equality
        // built from it can match. The detail pane has the full key and
        // offers the filter there.
        <span
          className="msglist__col msglist__col--key"
          title="Key preview (truncated) — select the row to filter on the full key"
        >
          {message.key}
        </span>
      ) : (
        filterableCell(
          "msglist__col--key",
          {
            path: "envelope.key",
            literal: { kind: "string", value: message.key },
            supportsPresence: true,
          },
          message.key,
        )
      )}
      <span
        className="msglist__col msglist__col--size"
        title={`key ${message.keySize.toLocaleString()} B + value ${message.valueSize.toLocaleString()} B = ${message.sizeBytes.toLocaleString()} B (wire framing not counted)`}
      >
        {formatBytes(message.sizeBytes)}
      </span>
    </button>
  );
}
