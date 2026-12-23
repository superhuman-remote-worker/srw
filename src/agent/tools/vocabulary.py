"""The marker for a tool parameter that is an optional closed vocabulary."""

#: Write ``Optional[Annotated[SomeValue, KEEP_ORDER]]``, not
#: ``Optional[SomeValue]``. ``typing`` caches ``Optional[...]`` by equality, and
#: Literals with the same values in another order are equal. So a bare
#: ``Optional[Literal["high", "medium", "low"]]`` comes back as the openai
#: package's ``Optional[Literal["low", "medium", "high"]]`` while that one is
#: cached. The enum in the tool's schema then changes its order between calls,
#: which breaks the provider's prompt cache. The marker makes the key ours; it
#: does not appear in the schema.
KEEP_ORDER = "srw-tool-vocabulary"
