import { defineConfig, globalIgnores } from 'eslint/config';
import js from '@eslint/js';
import tseslint from 'typescript-eslint';
import boundaries from 'eslint-plugin-boundaries';
import globals from 'globals';

export default defineConfig([
  globalIgnores([
    '**/dist/**',
    '**/.next/**',
    '**/node_modules/**',
    'packages/proto/gen/**',
    '**/*.config.mjs',
  ]),
  js.configs.recommended,
  ...tseslint.configs.recommended,
  {
    languageOptions: {
      globals: { ...globals.node },
    },
    rules: {
      '@typescript-eslint/no-unused-vars': ['error', { argsIgnorePattern: '^_' }],
      '@typescript-eslint/no-explicit-any': 'error',
    },
  },

  // Type-aware linting for backend services. Scoped to services/ because it
  // requires every linted file to belong to a tsconfig project; widening it
  // to apps/ or tooling would need their projects wired up too.
  {
    // src only: each service's tsconfig.json excludes test/, and type-aware
    // linting errors on any file outside a project.
    files: ['services/**/src/**/*.ts'],
    extends: [...tseslint.configs.recommendedTypeChecked],
    languageOptions: {
      parserOptions: {
        projectService: true,
        tsconfigRootDir: import.meta.dirname,
      },
    },
    rules: {
      // The two that justify type-aware linting on this codebase: an
      // un-awaited promise in a shutdown path or a request handler fails
      // silently, and no non-type-aware rule can see it.
      '@typescript-eslint/no-floating-promises': 'error',
      '@typescript-eslint/no-misused-promises': 'error',
      // Nest's decorator metadata and untyped library surfaces produce a lot
      // of these. Warn so they stay visible without blocking a lint run.
      '@typescript-eslint/no-unsafe-assignment': 'warn',
      '@typescript-eslint/no-unsafe-member-access': 'warn',
      '@typescript-eslint/no-unsafe-call': 'warn',
      '@typescript-eslint/no-unsafe-argument': 'warn',
      '@typescript-eslint/no-unsafe-return': 'warn',
    },
  },

  // Module boundary enforcement for the consolidated control app. This is
  // what keeps the ten collapsed services extractable later.
  //
  // Under eslint-plugin-boundaries v7 an element is a *folder*, so a module
  // is one element and its public surface is expressed with the entry-point
  // rule rather than by typing index.ts separately.
  {
    files: ['services/control/src/**/*.ts'],
    plugins: { boundaries },
    settings: {
      // Required: without a TypeScript-aware resolver, extensionless relative
      // imports resolve to "unknown" and boundaries silently skips them — the
      // rules load, match elements, and enforce nothing.
      'import/resolver': {
        typescript: { project: ['services/*/tsconfig.json'] },
      },
      // Ordered most-specific first — the first matching pattern wins, so
      // `root` must come last or it would swallow modules and shared.
      'boundaries/elements': [
        {
          type: 'module',
          pattern: 'services/control/src/modules/*',
          partialMatch: false,
          capture: ['moduleName'],
        },
        { type: 'shared', pattern: 'services/control/src/shared', partialMatch: false },
        { type: 'root', pattern: 'services/control/src', partialMatch: false },
      ],
    },
    rules: {
      // One rule expresses both concerns: which element types may depend on
      // which, and that a module is reachable only through its index.ts.
      // (boundaries/entry-point is itself deprecated in v7 — its job is done
      // here by the `fileInternalPath` selector.)
      'boundaries/dependencies': [
        'error',
        {
          default: 'disallow',
          message:
            'Import another module only through its public index.ts (e.g. `../channel`). Deep imports across modules defeat the boundary that keeps this app extractable.',
          policies: [
            {
              from: { element: { type: 'root' } },
              allow: [
                { element: { type: 'module', fileInternalPath: 'index.ts' } },
                { element: { type: 'shared' } },
              ],
            },
            {
              from: { element: { type: 'module' } },
              allow: [
                // Its own internals, whatever the file.
                {
                  element: {
                    type: 'module',
                    captured: { moduleName: '{{from.captured.moduleName}}' },
                  },
                },
                // Any other module, but only its public surface.
                { element: { type: 'module', fileInternalPath: 'index.ts' } },
                { element: { type: 'shared' } },
              ],
            },
            { from: { element: { type: 'shared' } }, allow: [{ element: { type: 'shared' } }] },
          ],
        },
      ],
    },
  },
]);
