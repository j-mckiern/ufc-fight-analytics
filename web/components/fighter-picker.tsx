"use client";

import { useEffect, useId, useRef, useState, type KeyboardEvent } from "react";
import type { Corner } from "../lib/fights.ts";

export type Choice = { id: string; name: string };
type Option = Choice & { note: string };

type Props = { corner: Corner; label: string; value: Choice; onPick: (choice: Choice) => void };

/** Type part of a name, then choose with the mouse or the arrow keys. */
export function FighterPicker({ corner, label, value, onPick }: Props) {
  const id = useId();
  const input = useRef<HTMLInputElement>(null);
  const [query, setQuery] = useState<string | null>(null); // null when not being edited
  const [options, setOptions] = useState<Option[] | null>(null);
  const [active, setActive] = useState(0);
  const typed = query?.trim() ?? "";

  useEffect(() => {
    if (!typed) return setOptions(null);
    const request = new AbortController();
    const timer = setTimeout(async () => {
      try {
        const response = await fetch(`/search?q=${encodeURIComponent(typed)}`, { signal: request.signal });
        setOptions(response.ok ? await response.json() : []);
        setActive(0);
      } catch {
        if (!request.signal.aborted) setOptions([]);
      }
    }, 120);
    return () => {
      clearTimeout(timer);
      request.abort();
    };
  }, [typed]);

  // The box keeps focus after a pick, so select the new name for typing over.
  useEffect(() => {
    if (document.activeElement === input.current) input.current?.select();
  }, [value.id]);

  const close = () => {
    setQuery(null);
    setOptions(null);
  };
  const pick = ({ id, name }: Option) => {
    onPick({ id, name });
    close();
  };
  const onKeyDown = (e: KeyboardEvent) => {
    if (e.key === "Escape") return close();
    if (!options?.length) return;
    if (e.key === "Enter") pick(options[active]);
    else if (e.key === "ArrowDown") setActive((active + 1) % options.length);
    else if (e.key === "ArrowUp") setActive((active + options.length - 1) % options.length);
    else return;
    e.preventDefault();
  };

  return (
    <div className={`picker corner-${corner}`}>
      <label htmlFor={id}>{label}</label>
      <input
        ref={input}
        id={id}
        className="field"
        role="combobox"
        aria-expanded={options !== null}
        aria-controls={`${id}-list`}
        aria-autocomplete="list"
        aria-activedescendant={options?.length ? `${id}-${active}` : undefined}
        autoComplete="off"
        spellCheck={false}
        placeholder="Type a name"
        value={query ?? value.name}
        onFocus={(e) => e.target.select()}
        // Select the whole name on click; the browser would place a cursor instead.
        onMouseDown={(e) => {
          if (query !== null) return;
          e.preventDefault();
          e.currentTarget.focus();
          e.currentTarget.select();
        }}
        onChange={(e) => setQuery(e.target.value)}
        onKeyDown={onKeyDown}
        onBlur={close}
      />
      {options && (
        <ul id={`${id}-list`} role="listbox" aria-label={label}>
          {options.length === 0 && <li className="none muted">No fighter by that name</li>}
          {options.map((option, i) => (
            <li
              key={option.id}
              id={`${id}-${i}`}
              role="option"
              aria-selected={i === active}
              // Keeps focus in the input, so blur does not close the list first.
              onMouseDown={(e) => e.preventDefault()}
              onClick={() => pick(option)}
            >
              <span>{option.name}</span>
              <span className="muted small">{option.note}</span>
            </li>
          ))}
        </ul>
      )}
    </div>
  );
}
