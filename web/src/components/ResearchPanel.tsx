import { useEffect, useId, useMemo, useRef, useState } from "react";
import { GeoCompareApi } from "../lib/api";
import { stateOptions } from "../lib/geo-options";
import { datasetLabel, researchCsv, researchWikitext } from "../lib/research-export";
import { downloadFile } from "../lib/table-export";
import { formatResearchValue } from "../lib/research-format";
import type { ApiConfig, DatasetCatalog, ResearchTable, ResearchTableRow, ResearchUniverse } from "../lib/types";
import { SectionCard } from "./SectionCard";

const DEFAULT_METRICS = ["population", "population_density", "per_capita_income", "median_household_income", "median_family_income"];
const PAGE_SIZE = 50;
const universeLabels: Record<ResearchUniverse, string> = {
  states: "States", counties: "Counties", places: "Places", tracts: "Census tracts",
};

type ResearchPanelProps = {
  config: ApiConfig;
  catalog: DatasetCatalog | null | undefined;
  active: boolean;
  onOpenProfile: (row: ResearchTableRow) => void;
};

export function ResearchPanel({ config, catalog, active, onOpenProfile }: ResearchPanelProps) {
  const api = useMemo(() => new GeoCompareApi(config), [config]);
  const [universe, setUniverse] = useState<ResearchUniverse>("places");
  const [state, setState] = useState("");
  const [stateValidationAttempted, setStateValidationAttempted] = useState(false);
  const stateSelect = useRef<HTMLSelectElement>(null);
  const stateMessageId = useId();
  const stateRequired = universe !== "states";
  const stateError = stateValidationAttempted && stateRequired && !state;
  const [selected, setSelected] = useState(DEFAULT_METRICS);
  const [sort, setSort] = useState("name");
  const [direction, setDirection] = useState<"asc" | "desc">("asc");
  const [table, setTable] = useState<ResearchTable | null>(null);
  const [page, setPage] = useState(0);
  const [running, setRunning] = useState(false);
  const [error, setError] = useState("");
  const activeRequest = useRef<AbortController | null>(null);
  useEffect(() => () => activeRequest.current?.abort(), []);
  const returnContext = useRef<{ link: HTMLAnchorElement; scrollY: number } | null>(null);

  // Keep the table mounted while a profile is open, then restore the reader's
  // place and keyboard focus when they return.
  useEffect(() => {
    if (!active || !returnContext.current) return;
    const context = returnContext.current;
    returnContext.current = null;
    const frame = window.requestAnimationFrame(() => {
      window.scrollTo({ top: context.scrollY, behavior: "instant" });
      context.link.focus({ preventScroll: true });
    });
    return () => window.cancelAnimationFrame(frame);
  }, [active]);

  function toggleMetric(key: string) {
    setSelected((current) => current.includes(key) ? current.filter((value) => value !== key) : [...current, key]);
    if (sort === key && selected.includes(key)) setSort("name");
  }

  async function run() {
    if (stateRequired && !state) {
      setStateValidationAttempted(true);
      stateSelect.current?.focus();
      return;
    }
    setStateValidationAttempted(false);
    activeRequest.current?.abort();
    const controller = new AbortController();
    activeRequest.current = controller;
    setRunning(true);
    setError("");
    setTable(null);
    setPage(0);
    try {
      const result = await api.researchTable({
        universe, state, metrics: selected.join(","), sort, direction,
      }, controller.signal);
      if (!controller.signal.aborted) setTable(result);
    } catch (cause) {
      if (!controller.signal.aborted) {
        setError(cause instanceof Error ? cause.message : "Research table unavailable.");
      }
    } finally {
      if (activeRequest.current === controller) setRunning(false);
    }
  }

  const fields = catalog?.research_fields ?? [];
  const totalPages = table ? Math.max(1, Math.ceil(table.count / PAGE_SIZE)) : 1;
  const rows = table?.rows.slice(page * PAGE_SIZE, (page + 1) * PAGE_SIZE) ?? [];
  const canRun = !!catalog?.dataset.research_available && !!selected.length && !running;
  const canExport = !!table?.complete && !!table.count;

  return (
    <div className="research-workspace">
      <SectionCard eyebrow="Public data" title="Research tables" subtitle="Build a complete, reproducible table across one geographic scope.">
        {catalog === undefined ? <p role="status" className="analysis-note">Loading dataset metadata…</p> : null}
        {catalog === null ? <p role="status" className="analysis-note">This API does not provide research metadata. Update the backend to enable research tables.</p> : null}
        {catalog && (
          <div className="research-source">
            <strong>{datasetLabel(catalog.dataset)}</strong>
            <p>{catalog.dataset.research_available
              ? "Source values are captured before custom overlays are applied."
              : "This dataset predates public research snapshots. Rebuild from its source files to enable these tables; existing queries remain available."}</p>
            {catalog.dataset.kind === "synthetic" && <p>Illustrative data only — do not cite or publish these estimates.</p>}
            {catalog.dataset.kind === "unknown" && <p>The data period is not established. Verify source provenance before publication.</p>}
            {catalog.dataset.acs_end_year && catalog.dataset.gazetteer_year
              && catalog.dataset.acs_end_year !== catalog.dataset.gazetteer_year
              ? <p>ACS and Gazetteer years differ; check geographic comparability before publication.</p> : null}
          </div>
        )}
        <form className="research-form" noValidate onSubmit={(event) => { event.preventDefault(); void run(); }}>
          <label>
            <span>Geography type</span>
            <select aria-label="Geography type" value={universe} onChange={(event) => {
              setUniverse(event.target.value as ResearchUniverse);
              setStateValidationAttempted(false);
            }}>
              {Object.entries(universeLabels).map(([value, label]) => <option value={value} key={value}>{label}</option>)}
            </select>
          </label>
          <label>
            <span>State {stateRequired ? <small className="research-field-help">(required)</small> : null}</span>
            <select
              ref={stateSelect}
              aria-label="State"
              aria-describedby={stateMessageId}
              aria-invalid={stateError}
              value={state}
              required={stateRequired}
              onChange={(event) => {
                setState(event.target.value);
                setStateValidationAttempted(false);
              }}
            >
              <option value="">{stateRequired ? "Choose a state" : "All states"}</option>
              {stateOptions.map((option) => <option value={option.value} key={option.value}>{option.label}</option>)}
            </select>
            <small
              id={stateMessageId}
              className={stateError ? "research-field-help research-error" : "research-field-help"}
              role={stateError ? "alert" : undefined}
            >
              {stateError ? "Choose a state before building the table."
                : stateRequired ? "A state is required for this geography type."
                : "Leave blank to include all states."}
            </small>
          </label>
          <fieldset className="research-fieldset">
            <legend>Metrics</legend>
            {fields.map((field) => (
              <label className="inline-toggle" key={field.key}>
                <input type="checkbox" checked={selected.includes(field.key)} onChange={() => toggleMetric(field.key)} />
                <span>{field.label} <small>· {field.unit}</small>{field.key === "median_family_income" && !catalog?.dataset.family_income_available ? " (source unavailable; blank)" : ""}</span>
              </label>
            ))}
          </fieldset>
          <label>
            <span>Sort by</span>
            <select aria-label="Sort by" value={sort} onChange={(event) => setSort(event.target.value)}>
              <option value="name">Geography name</option>
              {fields.filter((field) => selected.includes(field.key)).map((field) => <option value={field.key} key={field.key}>{field.label}</option>)}
            </select>
          </label>
          <label>
            <span>Direction</span>
            <select aria-label="Direction" value={direction} onChange={(event) => setDirection(event.target.value as "asc" | "desc")}>
              <option value="asc">Ascending</option>
              <option value="desc">Descending</option>
            </select>
          </label>
          <button type="submit" className="primary-button" disabled={!canRun}>{running ? "Building table…" : "Build complete table"}</button>
        </form>
        <p className="analysis-note">Includes every record in the selected dataset scope, up to {catalog?.max_rows.toLocaleString() ?? "10,000"} rows. Larger requests are rejected rather than silently truncated. Estimates and missing values must be checked against the original Census tables. A plus or minus suffix indicates an open-ended median interval, not an exact estimate.</p>
        {error && <p role="alert" className="research-error">{error}</p>}
      </SectionCard>
      {table && (
        <SectionCard eyebrow="Results" title={`${table.count.toLocaleString()} geographies`} subtitle={datasetLabel(table.dataset)}>
          <div className="result-toolbar">
            <p className="analysis-note">{table.complete ? "Complete dataset scope" : "Incomplete table"} · Preview pages of {PAGE_SIZE}. Select a geography to explore its profile.</p>
            <div className="export-actions">
              <button type="button" className="secondary-button" disabled={!canExport} onClick={() => downloadFile("geoexplore-research.csv", researchCsv(table), "text/csv;charset=utf-8")}>Download full CSV</button>
              <button type="button" className="text-link" disabled={!canExport} onClick={() => downloadFile("geoexplore-research.wiki", researchWikitext(table), "text/plain;charset=utf-8")}>Download draft wiki table</button>
            </div>
          </div>
          {table.fields.some((field) => field.key === "median_family_income") && !table.dataset.family_income_available && (
            <p className="analysis-note">Median family income is unavailable for this dataset; cells remain blank. Do not substitute household income.</p>
          )}
          {table.count ? (
            <>
              <div className="research-table-scroll" tabIndex={0} role="region" aria-label="Research table">
                <table className="research-table">
                  <thead><tr><th scope="col">Geography</th><th scope="col">GEOID</th>
                    {table.fields.map((field) => <th scope="col" key={field.key}>{field.label}<small>{field.unit} · {field.source}</small></th>)}
                  </tr></thead>
                  <tbody>{rows.map((row) => <tr key={row.geoid}><th scope="row">
                    <a
                      className="text-link research-geography-link"
                      href={`?geoid=${encodeURIComponent(row.geoid)}`}
                      onClick={(event) => {
                        // Modified clicks keep native new-tab/window behavior.
                        if (event.defaultPrevented || event.button !== 0 || event.metaKey
                          || event.ctrlKey || event.shiftKey || event.altKey) return;
                        event.preventDefault();
                        returnContext.current = { link: event.currentTarget, scrollY: window.scrollY };
                        onOpenProfile(row);
                      }}
                    >{row.name}</a>
                    </th><td>{row.geoid}</td>
                    {table.fields.map((field) => <td key={field.key}>{formatResearchValue(field, row.values[field.key])}</td>)}
                  </tr>)}</tbody>
                </table>
              </div>
              <div className="result-toolbar research-pagination">
                <button type="button" className="secondary-button" disabled={page === 0} onClick={() => setPage(page - 1)}>Previous</button>
                <span aria-live="polite">Page {page + 1} of {totalPages}</span>
                <button type="button" className="secondary-button" disabled={page + 1 >= totalPages} onClick={() => setPage(page + 1)}>Next</button>
              </div>
            </>
          ) : <p>No geographies were present in this dataset for the selected scope.</p>}
          <p className="analysis-note">CSV and wiki downloads contain the entire result set, not just this page. CSV values remain unformatted for analysis. Cite the original Census dataset and verify margins of error before publication.</p>
        </SectionCard>
      )}
    </div>
  );
}
