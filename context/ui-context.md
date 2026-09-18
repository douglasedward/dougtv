# UI Context

**No visual design exists yet, deliberately.** `apps/web` is a Next.js
skeleton with Tailwind wired and a single `<h1>DougTV</h1>`. The UI is not
where this project's hours go; it exists to prove the media path end to end
and to display measurements. Define the tokens below when the first real
screen needs them, not before, and record the choice here.

## Theme

Undecided. The first screen is the Phase 1b player (Task 16), which the plan
specifies as functional rather than styled.

## Colors

No tokens defined. When they are, define them as CSS custom properties in
`apps/web/src/app/globals.css` and expose them through `tailwind.config.ts`
`theme.extend`, rather than using hex values in components.

| Role            | CSS Variable       | Value |
| --------------- | ------------------ | ----- |
| Page background | `--bg-base`        | —     |
| Surface         | `--bg-surface`     | —     |
| Primary text    | `--text-primary`   | —     |
| Muted text      | `--text-muted`     | —     |
| Primary accent  | `--accent-primary` | —     |
| Border          | `--border-default` | —     |
| Error           | `--state-error`    | —     |
| Success         | `--state-success`  | —     |

## Typography

Browser defaults. No font is loaded.

## Border Radius

Not defined.

## Component Library

None. Tailwind 3 utilities only; no shadcn/ui or other kit is installed.

## Layout Patterns

- **Home** (`src/app/page.tsx`): a link to the watch page (1b Task 16).
- **Watch** (`src/app/watch/[slug]/page.tsx`, 1b): a `<video>` driven by
  hls.js, max width 960px, a rendition `<select>`, and a readout of measured
  latency. The page resolves its playlist URL from the channel slug.
- Viewer and broadcaster studio will be route groups in the one app, not
  separate apps.

## Icons

None.
