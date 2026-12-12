from collections.abc import Callable, Iterable


class FakeRDD[T]:
    """In-memory stand-in for the RDD methods the projects use (no Spark)."""

    def __init__(self, items: Iterable[T]) -> None:
        self._items = list(items)
        self.cached = False

    def map[U](self, f: Callable[[T], U]) -> "FakeRDD[U]":
        return FakeRDD(f(x) for x in self._items)

    def filter(self, f: Callable[[T], bool]) -> "FakeRDD[T]":
        return FakeRDD(x for x in self._items if f(x))

    def mapValues[K, V, U](self: "FakeRDD[tuple[K, V]]", f: Callable[[V], U]) -> "FakeRDD[tuple[K, U]]":  # noqa: N802
        return FakeRDD((k, f(v)) for k, v in self._items)

    def reduceByKey[K, V](self: "FakeRDD[tuple[K, V]]", f: Callable[[V, V], V]) -> "FakeRDD[tuple[K, V]]":  # noqa: N802
        acc: dict[K, V] = {}
        for k, v in self._items:
            acc[k] = f(acc[k], v) if k in acc else v
        return FakeRDD(acc.items())

    def collectAsMap[K, V](self: "FakeRDD[tuple[K, V]]") -> dict[K, V]:  # noqa: N802
        return dict(self._items)

    def count(self) -> int:
        return len(self._items)

    def cache(self) -> "FakeRDD[T]":
        self.cached = True
        return self
