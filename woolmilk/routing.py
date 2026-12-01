import threading
import time
from collections import Counter
from functools import cache
from itertools import count

import datafusion.functions.spark as spark
import pyarrow as pa
import pyarrow.compute as pc
from datafusion import SessionConfig, SessionContext, col, lit
from pyarrow import flight

from woolmilk.runtime_config import RuntimeConfig

sent = Counter()
totals = Counter()
sent_lock = threading.Lock()


@cache
def client(address):
    return flight.FlightClient(f"grpc://{address}")


def targets(config, start_targets):
    return start_targets if config.forward_nodes is None else config.forward_nodes


def accept(raw):
    """A node never switches to a target that is down."""
    config = RuntimeConfig.from_json(raw)
    for address in config.forward_nodes or []:
        try:
            client(address).wait_for_available(timeout=2)
        except flight.FlightError:
            raise ValueError(f"unreachable: {address}")
    return config


def metrics():
    """What this node has sent and how long splitting took, reported by GET_INFO."""
    with sent_lock:
        return dict(totals, rows_sent=dict(sent))


@cache
def hash_target(total):
    """The hash can be negative, the target must not be."""
    hashed = spark.xxhash64(col("key"))
    return ((hashed % lit(total)) + lit(total)) % lit(total)


def by_hash(keys, targets):
    """Hashes in DataFusion, because pyarrow has no hash function for columns."""
    ctx = SessionContext(SessionConfig().with_target_partitions(1))
    rows = ctx.from_arrow(pa.record_batch([keys], ["key"]))
    chosen = rows.select(hash_target(len(targets))).to_arrow_table()
    return chosen.column(0).combine_chunks()


def by_range(keys, bounds):
    """Bounds [100, 200] split keys into below 100, 100 to 199 and the rest."""
    chosen = pa.scalar(0, pa.int64())
    for bound in bounds:
        reached = pc.greater_equal(keys, pa.scalar(bound, pa.float64()))
        chosen = pc.add(chosen, pc.cast(reached, pa.int64()))
    return chosen


class Router:
    """Picks targets for rows; round robin starts at an offset per sender."""

    def __init__(self, offset=0):
        self.turn = count(offset)

    def partition(self, batch, config, targets):
        if len(targets) <= 1:
            return [(address, batch) for address in targets]
        if config.partitioning is None:
            return [(targets[next(self.turn) % len(targets)], batch)]
        keys = batch.column(config.partition_key)
        if config.partitioning == "hash":
            chosen = by_hash(keys, targets)
        else:
            chosen = by_range(keys, config.bounds)
        order = pc.sort_indices(chosen)
        ordered = batch.take(order)
        runs = pc.run_end_encode(chosen.take(order))
        parts = []
        start = 0
        for index, end in zip(runs.values.to_pylist(), runs.run_ends.to_pylist()):
            parts.append((targets[index], ordered.slice(start, end - start)))
            start = end
        return parts


class Writer:
    """Stands in for a Flight writer and follows target changes batch by batch."""

    def __init__(self, descriptor, schema, options, current_config, start_targets, offset=0):
        self.descriptor = descriptor
        self.schema = schema
        self.options = options
        self.current_config = current_config
        self.start_targets = start_targets
        self.router = Router(offset)
        self.streams = {}

    def write_batch(self, batch):
        self.write_with_metadata(batch, None)

    def write_with_metadata(self, batch, metadata):
        config = self.current_config()
        chosen = targets(config, self.start_targets)
        for dropped in set(self.streams) - set(chosen):
            self.streams.pop(dropped).done_writing()
        start = time.perf_counter()
        parts = self.router.partition(batch, config, chosen)
        split_seconds = time.perf_counter() - start
        bytes_out = batch.nbytes if parts else 0
        with sent_lock:
            totals["split_seconds"] += split_seconds
            totals["bytes_out"] += bytes_out
        for address, part in parts:
            if address not in self.streams:
                self.streams[address], _ = client(address).do_put(self.descriptor, self.schema, options=self.options)
            if metadata is None:
                self.streams[address].write_batch(part)
            else:
                self.streams[address].write_with_metadata(part, metadata)
            with sent_lock:
                sent[address] += part.num_rows

    def done_writing(self):
        for stream in self.streams.values():
            stream.done_writing()
