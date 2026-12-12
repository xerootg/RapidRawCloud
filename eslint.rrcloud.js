// RapidRawCloud fork-owned UI (see src/CLAUDE.md): the sync and Quick Cull
// panels use English literals rather than i18next keys, so the literal-string
// rule does not apply to them. Upstream's own files keep the rule.
module.exports = {
  files: ['src/components/panel/sync/**/*.{ts,tsx}', 'src/components/quickcull/**/*.{ts,tsx}'],
  rules: {
    'i18next/no-literal-string': 'off',
  },
};
