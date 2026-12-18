"""Explicit transaction ownership for a borrowed PostgreSQL control_plane connection."""

from contextlib import AbstractContextManager
from types import TracebackType
from typing import Protocol, Self

from psycopg import sql
from psycopg.pq import TransactionStatus
from psycopg.rows import DictRow, RowFactory, dict_row

from services.control_plane.repositories.errors import TransactionRequiredError
from services.control_plane.repositories.postgres import (
    ConnectionInfo,
    PostgresAssetBindingRepository,
    PostgresAssetQualitySnapshotRepository,
    PostgresAuditTraceRepository,
    PostgresDataAssetRepository,
    PostgresDomainRepository,
    PostgresRbacPolicyRepository,
    PostgresSemanticMetricRepository,
    RowCursor,
    SqlConnection,
    database_errors,
)
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork
from services.control_plane.repositories.records import PostgresRecords


class TransactionConnection(SqlConnection, Protocol):
    @property
    def autocommit(self) -> bool: ...
    def commit(self) -> None: ...
    def rollback(self) -> None: ...


class _Lease:
    """A repository saved by a caller cannot join a later transaction on this connection."""

    def __init__(self, connection: TransactionConnection) -> None:
        self.connection = connection
        self.active = False

    @property
    def info(self) -> ConnectionInfo:
        if not self.active:
            raise TransactionRequiredError("The unit of work has no active transaction")
        return self.connection.info

    def cursor(self, *, row_factory: RowFactory[DictRow]) -> AbstractContextManager[RowCursor]:
        return self.connection.cursor(row_factory=row_factory)

    def transaction(self) -> AbstractContextManager[object]:
        return self.connection.transaction()


class PostgresControlPlaneUnitOfWork(ControlPlaneUnitOfWork):
    def __init__(self, connection: TransactionConnection) -> None:
        self._connection = connection
        self._entered = False
        self._bind()

    def _bind(self) -> None:
        self._lease = _Lease(self._connection)
        self.records = PostgresRecords(self._lease)
        self.domains = PostgresDomainRepository(self._lease)
        self.data_assets = PostgresDataAssetRepository(self._lease)
        self.asset_bindings = PostgresAssetBindingRepository(self._lease)
        self.semantic_metrics = PostgresSemanticMetricRepository(self._lease)
        self.rbac_policies = PostgresRbacPolicyRepository(self._lease)
        self.asset_quality_snapshots = PostgresAssetQualitySnapshotRepository(self._lease)
        self.audit_traces = PostgresAuditTraceRepository(self._lease)

    def __enter__(self) -> Self:
        with database_errors():
            if (
                self._entered
                or self._connection.autocommit
                or self._connection.info.transaction_status != TransactionStatus.IDLE
            ):
                raise TransactionRequiredError("Expected an idle, non-autocommit connection")
            self._bind()
            try:
                with self._connection.cursor(row_factory=dict_row) as cursor:
                    cursor.execute(sql.SQL("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE"), ())
            except BaseException:
                self._connection.rollback()
                raise
        self._entered = self._lease.active = True
        return self

    def set_queue_claim(self) -> None:
        """Only for a single SKIP LOCKED acquisition and its versioned state transition."""
        if not self._lease.active:
            raise TransactionRequiredError("No active snapshot")
        with database_errors(), self._connection.cursor(row_factory=dict_row) as cursor:
            cursor.execute(sql.SQL("SET TRANSACTION ISOLATION LEVEL READ COMMITTED"), ())

    def set_read_only(self) -> None:
        if not self._lease.active:
            raise TransactionRequiredError("No active snapshot")
        with database_errors(), self._connection.cursor(row_factory=dict_row) as cursor:
            cursor.execute(sql.SQL("SET TRANSACTION READ ONLY"), ())

    def commit(self) -> None:
        if not self._lease.active:
            raise TransactionRequiredError("No transaction to commit")
        try:
            with database_errors():
                # PostgreSQL can acknowledge COMMIT of an aborted transaction as ROLLBACK.
                if self._connection.info.transaction_status != TransactionStatus.INTRANS:
                    raise TransactionRequiredError("The transaction is not committable")
                self._connection.commit()
        except BaseException:
            self.rollback()
            raise
        self._lease.active = False

    def rollback(self) -> None:
        if not self._lease.active:
            raise TransactionRequiredError("No transaction to roll back")
        self._lease.active = False
        with database_errors():
            self._connection.rollback()

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        try:
            if self._lease.active:
                self.rollback()
        finally:
            self._entered = False
