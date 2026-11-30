import { useRef, type KeyboardEvent, type PointerEvent } from "react";
import type { Section } from "./recording";

const TRACK_WIDTH = 1000;
const TRACK_HEIGHT = 44;

// The shortest section that can be picked, as a part of the whole run. A
// section with no length has nothing to show.
const SHORTEST_SECTION_SHARE = 0.005;
// How far one press of an arrow key moves an end of the section, as a part
// of the whole run.
const KEY_STEP_SHARE = 0.01;

function formatMoment(milliseconds: number): string {
  return `${(milliseconds / 1000).toFixed(2)} s`;
}

// What a press on the track is dragging: one end of the section, the whole
// section, or a new section drawn from where the press landed.
type Drag =
  | { kind: "start" }
  | { kind: "end" }
  | { kind: "move"; grabbedMs: number; section: Section }
  | { kind: "new"; anchorMs: number };

// The statement's run from its start to its end, or to now while it is
// still running: the CPU its workers used along it and where each dataflow
// started.
//
// While the statement runs there is nothing to pick: the pipeline shows the
// run so far. Once it has finished, the track carries the section of the run
// the pipeline shows, first the whole run. Either end of the section drags,
// the section drags as a whole, and dragging outside it draws a new one.
export function Timeline(props: {
  // How long the statement has run so far, or ran.
  endMs: number;
  isRunning: boolean;
  // The section the pipeline shows. While the statement runs it is the run
  // so far.
  section: Section;
  // Cores' worth of CPU in use through the run, in equal stretches of it.
  coresBusySamples: number[];
  // The most cores the samples could show: how many workers are looked at.
  coresBusyCeiling: number;
  // When each dataflow started.
  dataflowStartsMs: number[];
  onPickSection: (section: Section) => void;
}) {
  const { endMs, isRunning, section, coresBusySamples, coresBusyCeiling } = props;
  const drag = useRef<Drag>();
  const shortestMs = endMs * SHORTEST_SECTION_SHARE;
  const isWholeRun = section.startMs <= 0 && section.endMs >= endMs;

  const readPointerMs = (event: PointerEvent<HTMLDivElement>) => {
    const bounds = event.currentTarget.getBoundingClientRect();
    return Math.min(1, Math.max(0, (event.clientX - bounds.left) / bounds.width)) * endMs;
  };

  const moveStart = (startMs: number) =>
    props.onPickSection({ startMs: Math.min(Math.max(0, startMs), section.endMs - shortestMs), endMs: section.endMs });
  const moveEnd = (sectionEndMs: number) =>
    props.onPickSection({
      startMs: section.startMs,
      endMs: Math.max(Math.min(endMs, sectionEndMs), section.startMs + shortestMs),
    });

  const startDrag = (event: PointerEvent<HTMLDivElement>) => {
    if (isRunning) return;
    const pressedMs = readPointerMs(event);
    const pressed = (event.target as HTMLElement).dataset.sectionEnd;
    if (pressed === "start" || pressed === "end") {
      drag.current = { kind: pressed };
    } else if (!isWholeRun && pressedMs >= section.startMs && pressedMs <= section.endMs) {
      drag.current = { kind: "move", grabbedMs: pressedMs, section };
    } else {
      drag.current = { kind: "new", anchorMs: pressedMs };
    }
    event.currentTarget.setPointerCapture(event.pointerId);
  };

  const continueDrag = (event: PointerEvent<HTMLDivElement>) => {
    const dragging = drag.current;
    if (!dragging || !event.currentTarget.hasPointerCapture(event.pointerId)) return;
    const pointerMs = readPointerMs(event);
    if (dragging.kind === "start") {
      moveStart(pointerMs);
    } else if (dragging.kind === "end") {
      moveEnd(pointerMs);
    } else if (dragging.kind === "move") {
      // The section keeps its length and stops at either end of the run.
      const lengthMs = dragging.section.endMs - dragging.section.startMs;
      const startMs = Math.min(
        endMs - lengthMs,
        Math.max(0, dragging.section.startMs + pointerMs - dragging.grabbedMs),
      );
      props.onPickSection({ startMs, endMs: startMs + lengthMs });
    } else if (Math.abs(pointerMs - dragging.anchorMs) >= shortestMs) {
      props.onPickSection({
        startMs: Math.min(dragging.anchorMs, pointerMs),
        endMs: Math.max(dragging.anchorMs, pointerMs),
      });
    }
  };

  const moveEndWithKeys = (event: KeyboardEvent<HTMLSpanElement>, which: "start" | "end") => {
    const stepMs = endMs * KEY_STEP_SHARE;
    const move = which === "start" ? moveStart : moveEnd;
    const atMs = which === "start" ? section.startMs : section.endMs;
    if (event.key === "ArrowLeft") move(atMs - stepMs);
    else if (event.key === "ArrowRight") move(atMs + stepMs);
    else if (event.key === "Home") move(0);
    else if (event.key === "End") move(endMs);
    else return;
    event.preventDefault();
  };

  // The CPU in use as an area along the track, tallest where every worker
  // looked at was busy.
  const sampleWidth = TRACK_WIDTH / coresBusySamples.length;
  const areaTop = coresBusySamples
    .map((coresBusy, sample) => {
      const height = (Math.min(coresBusy, coresBusyCeiling) / coresBusyCeiling) * (TRACK_HEIGHT - 4);
      const top = (TRACK_HEIGHT - height).toFixed(1);
      return `L${(sample * sampleWidth).toFixed(1)},${top} L${((sample + 1) * sampleWidth).toFixed(1)},${top}`;
    })
    .join(" ");
  const startPercent = endMs > 0 ? (section.startMs / endMs) * 100 : 0;
  const endPercent = endMs > 0 ? (section.endMs / endMs) * 100 : 100;

  return (
    <div className="timeline">
      <div
        className={isRunning ? "timeline-track is-running" : "timeline-track"}
        title={
          isRunning
            ? undefined
            : "Drag to pick the section of the run the pipeline shows. Double-click for the whole run."
        }
        onPointerDown={startDrag}
        onPointerMove={continueDrag}
        onPointerUp={() => {
          drag.current = undefined;
        }}
        onDoubleClick={() => {
          if (!isRunning) props.onPickSection({ startMs: 0, endMs });
        }}
      >
        <svg viewBox={`0 0 ${TRACK_WIDTH} ${TRACK_HEIGHT}`} preserveAspectRatio="none" aria-hidden="true">
          <path className="timeline-cpu" d={`M0,${TRACK_HEIGHT} ${areaTop} L${TRACK_WIDTH},${TRACK_HEIGHT} Z`} />
          {props.dataflowStartsMs.map((startMs, dataflow) => (
            <line
              key={dataflow}
              className="timeline-dataflow-start"
              x1={(startMs / endMs) * TRACK_WIDTH}
              x2={(startMs / endMs) * TRACK_WIDTH}
              y1={0}
              y2={TRACK_HEIGHT}
            />
          ))}
        </svg>
        {!isRunning && (
          <>
            <div className="timeline-outside" style={{ left: 0, width: `${startPercent}%` }} />
            <div className="timeline-outside" style={{ left: `${endPercent}%`, right: 0 }} />
            <div
              className={isWholeRun ? "timeline-section is-whole-run" : "timeline-section"}
              style={{ left: `${startPercent}%`, width: `${endPercent - startPercent}%` }}
            >
              {(["start", "end"] as const).map((which) => (
                <span
                  key={which}
                  className={`timeline-handle is-${which}`}
                  data-section-end={which}
                  role="slider"
                  tabIndex={0}
                  aria-label={which === "start" ? "Where the section shown starts" : "Where the section shown ends"}
                  aria-valuemin={0}
                  aria-valuemax={Math.round(endMs)}
                  aria-valuenow={Math.round(which === "start" ? section.startMs : section.endMs)}
                  aria-valuetext={formatMoment(which === "start" ? section.startMs : section.endMs)}
                  onKeyDown={(event) => moveEndWithKeys(event, which)}
                />
              ))}
            </div>
          </>
        )}
      </div>

      <div className="timeline-clock">
        {isRunning ? (
          <>
            {formatMoment(endMs)} <span>so far</span>
          </>
        ) : isWholeRun ? (
          <>
            {formatMoment(endMs)} <span>the whole run</span>
          </>
        ) : (
          <>
            {formatMoment(section.startMs)} – {formatMoment(section.endMs)}{" "}
            <span>
              {formatMoment(section.endMs - section.startMs)} of {formatMoment(endMs)}
            </span>
          </>
        )}
      </div>
    </div>
  );
}
