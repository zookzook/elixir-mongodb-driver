# BSON corpus fixtures

These fixtures are copied from MongoDB's
[`source/bson-corpus`](https://github.com/mongodb/specifications/tree/49d9ac24315a5d4b3d0ab367bdc42b4374dd5e6d/source/bson-corpus)
at specifications commit `49d9ac24315a5d4b3d0ab367bdc42b4374dd5e6d`.

The upstream corpus specification is in `bson-corpus.md`. To update the
fixtures, copy the JSON files in `source/bson-corpus/tests/` from a reviewed
specifications commit and update the pinned commit above.

`test/bson/corpus_test.exs` exercises the cases supported by this driver's
current BSON representation. It skips Extended JSON parsing (not implemented
here), DBPointer, BSON vector binary subtypes, deprecated multi-type data,
NaN payload preservation, and datetime roundtrips outside Elixir's supported
range. It also omits malformed inputs that the current decoder accepts,
including invalid UTF-8 and selected legacy binary-length errors.
