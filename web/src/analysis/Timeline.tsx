import { useRef, type KeyboardEvent, type PointerEvent } from "react";

// How far one step back or forward moves the moment being shown: the
// interval the backend has the server's workers report at.
export const STEP_MS = 100;

const PLAYBACK_SPEEDS = [0.1, 0.25, 0.5, 1, 2, 4];

const TRACK_WIDTH = 1000;
const TRACK_HEIGHT = 44;

function formatMoment(milliseconds: number): string {
  return `${(milliseconds / 1000).toFixed(2)} s`;
}

// The statement's run from its start to its end, or to now while it is
// still running: the CPU its workers used along it, where each dataflow
// started, and a mark at the moment the pipeline is showing. Dragging along
// it, the buttons and the arrow keys move that moment.
export function Timeline(props: {
  // How long the statement has run so far, or ran.
  endMs: number;
  // The moment being shown.
  atMs: number;
  // Whether the moment being shown is the end, and follows it as it moves.
  isFollowingEnd: boolean;
  isRunning: boolean;
  isPlaying: boolean;
  speed: number;
  // Cores' worth of CPU in use through the run, in equal stretches of it.
  coresBusySamples: number[];
  // The most cores the samples could show: how many workers are looked at.
  coresBusyCeiling: number;
  // When each dataflow started.
  dataflowStartsMs: number[];
  onSeek: (atMs: number) => void;
  onFollowEnd: () => void;
  onTogglePlaying: () => void;
  onChangeSpeed: (speed: number) => void;
}) {
  const { endMs, atMs, coresBusySamples, coresBusyCeiling } = props;
  const track = useRef<SVGSVGElement>(null);

  const seekToPointer = (event: PointerEvent<SVGSVGElement>) => {
    const bounds = event.currentTarget.getBoundingClientRect();
    const alongTrack = Math.min(1, Math.max(0, (event.clientX - bounds.left) / bounds.width));
    props.onSeek(alongTrack * endMs);
  };

  const stepBy = (milliseconds: number) => props.onSeek(Math.min(endMs, Math.max(0, atMs + milliseconds)));

  const moveWithKeys = (event: KeyboardEvent<SVGSVGElement>) => {
    if (event.key === "ArrowLeft") stepBy(-STEP_MS);
    else if (event.key === "ArrowRight") stepBy(STEP_MS);
    else if (event.key === "Home") props.onSeek(0);
    else if (event.key === "End") props.onFollowEnd();
    else if (event.key === " ") props.onTogglePlaying();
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
  const playheadX = endMs > 0 ? (atMs / endMs) * TRACK_WIDTH : TRACK_WIDTH;

  return (
    <div className="timeline">
      <div className="timeline-buttons">
        <button type="button" title="Back to the start" onClick={() => props.onSeek(0)}>
          ⏮
        </button>
        <button type="button" title={`Step back ${STEP_MS} ms`} onClick={() => stepBy(-STEP_MS)}>
          ◀
        </button>
        <button
          type="button"
          className="timeline-play"
          title={props.isPlaying ? "Pause" : "Play from here"}
          disabled={props.isFollowingEnd && props.isRunning}
          onClick={props.onTogglePlaying}
        >
          {props.isPlaying ? "⏸" : "▶"}
        </button>
        <button type="button" title={`Step forward ${STEP_MS} ms`} onClick={() => stepBy(STEP_MS)}>
          ▶
        </button>
        <button
          type="button"
          className={props.isFollowingEnd && props.isRunning ? "timeline-live is-following" : "timeline-live"}
          title={props.isRunning ? "Follow the statement as it runs" : "To the end"}
          onClick={props.onFollowEnd}
        >
          {props.isRunning ? "● live" : "⏭"}
        </button>
        <select
          className="timeline-speed"
          title="Playback speed"
          value={props.speed}
          onChange={(event) => props.onChangeSpeed(Number(event.target.value))}
        >
          {PLAYBACK_SPEEDS.map((speed) => (
            <option key={speed} value={speed}>
              {speed}×
            </option>
          ))}
        </select>
      </div>

      <svg
        ref={track}
        className="timeline-track"
        viewBox={`0 0 ${TRACK_WIDTH} ${TRACK_HEIGHT}`}
        preserveAspectRatio="none"
        role="slider"
        tabIndex={0}
        aria-label="The moment of the statement's run being shown"
        aria-valuemin={0}
        aria-valuemax={Math.round(endMs)}
        aria-valuenow={Math.round(atMs)}
        aria-valuetext={formatMoment(atMs)}
        onKeyDown={moveWithKeys}
        onPointerDown={(event) => {
          event.currentTarget.setPointerCapture(event.pointerId);
          seekToPointer(event);
        }}
        onPointerMove={(event) => {
          if (event.currentTarget.hasPointerCapture(event.pointerId)) seekToPointer(event);
        }}
      >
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
        <rect className="timeline-played" x={0} y={0} width={playheadX} height={TRACK_HEIGHT} />
        <line className="timeline-playhead" x1={playheadX} x2={playheadX} y1={0} y2={TRACK_HEIGHT} />
      </svg>

      <div className="timeline-clock">
        {formatMoment(atMs)} <span>/ {formatMoment(endMs)}</span>
      </div>
    </div>
  );
}
