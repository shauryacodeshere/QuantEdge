"""Read authoritative order diagnostics, fee totals and realized exit deltas."""

from datetime import datetime
from decimal import Decimal
from itertools import groupby
from statistics import mean

from quantedge.analytics.contracts import CostMetrics, MetricResult, TradeMetrics, absent, valid
from quantedge.analytics.metrics import ZERO, ratio
from quantedge.backtesting.contracts import BacktestReplayResult
from quantedge.portfolio.accounting import AccountingReport


def trade_summary(
    run: BacktestReplayResult, acct: AccountingReport
) -> tuple[TradeMetrics, CostMetrics, MetricResult, MetricResult]:
    missing = absent("missing", "no_execution_report")
    out = dict.fromkeys(TradeMetrics.model_fields, missing)
    ex = run.execution_report
    average_fees = absent("unsupported", "missing_position_fill_evidence")
    buy = sell = missing
    if ex is not None:
        diag = ex.diagnostics
        for name in (
            "orders_submitted",
            "orders_accepted",
            "orders_rejected",
            "orders_cancelled",
            "orders_expired",
        ):
            out[name] = valid(getattr(diag, name))
        fills = {f.fill_id: f for f in ex.fills}
        if (
            len(fills) != len(ex.fills)
            or len(fills) != diag.total_fills
            or len(fills) != acct.cost_breakdowns_count
        ):
            raise ValueError("Execution fills and accounting costs disagree.")
        out.update(
            fills=valid(len(fills)), partial_fills=valid(sum(f.is_partial for f in ex.fills))
        )
        buy = valid(sum((f.gross_notional for f in ex.fills if f.side.value == "BUY"), ZERO))
        sell = valid(sum((f.gross_notional for f in ex.fills if f.side.value == "SELL"), ZERO))
        out.update(
            dict.fromkeys(
                set(out)
                - {
                    "orders_submitted",
                    "orders_accepted",
                    "orders_rejected",
                    "orders_cancelled",
                    "orders_expired",
                    "fills",
                    "partial_fills",
                },
                absent("unsupported", "missing_position_fill_evidence"),
            )
        )
        out["open_episodes"] = valid(sum(p.quantity > 0 for p in acct.final_positions))
        if run.position_fill_entries is not None:
            entries = run.position_fill_entries
            if len(entries) != len(fills) or {e.fill_id for e in entries} != set(fills):
                raise ValueError("Position and execution fill identities disagree.")
            active: dict[str, tuple[datetime, Decimal, Decimal]] = {}
            closed: list[Decimal] = []
            durations: list[Decimal] = []
            charges: list[Decimal] = []
            quantities: dict[str, int] = {}
            seeded = False
            for e in entries:
                f = fills[e.fill_id or ""]
                if (
                    f.instrument_id != e.instrument_id
                    or f.quantity != abs(e.quantity_delta)
                    or f.order_id != e.order_id
                    or f.recognized_at_utc != e.timestamp_utc
                    or f.execution_price != e.price
                    or (f.side.value == "BUY") != (e.quantity_delta > 0)
                ):
                    raise ValueError("Position fill linkage mismatch.")
                before = e.quantity_after - e.quantity_delta
                if e.instrument_id not in quantities and before:
                    seeded = True
                elif before != quantities.get(e.instrument_id, 0):
                    raise ValueError("Discontinuous position evidence.")
                quantities[e.instrument_id] = e.quantity_after
                start, pnl, fee = active.get(e.instrument_id, (e.timestamp_utc, ZERO, ZERO))
                pnl += e.realized_net_pnl_delta
                fee += e.fees
                if e.quantity_after:
                    active[e.instrument_id] = (start, pnl, fee)
                else:
                    closed.append(pnl)
                    charges.append(fee)
                    durations.append(Decimal(str((e.timestamp_utc - start).total_seconds())))
                    active.pop(e.instrument_id, None)
            if sum((e.fees for e in entries), ZERO) != acct.cumulative_transaction_costs:
                raise ValueError("Position fill charges disagree with accounting.")
            if (
                sum((e.realized_net_pnl_delta for e in entries), ZERO)
                != acct.final_equity_snapshot.net_realized_pnl
            ):
                raise ValueError("Realized episode evidence disagrees with terminal P&L.")
            for position in acct.final_positions:
                if (
                    position.instrument_id in quantities
                    and quantities[position.instrument_id] != position.quantity
                ):
                    raise ValueError("Terminal position and fill evidence disagree.")
            if not seeded:
                open_pnl = sum((pnl for _, pnl, _ in active.values()), ZERO)
                open_fees = sum((fee for _, _, fee in active.values()), ZERO)
                closed_pnl, closed_fees = sum(closed, ZERO), sum(charges, ZERO)
                if (
                    closed_pnl + open_pnl != acct.final_equity_snapshot.net_realized_pnl
                    or closed_fees + open_fees != acct.cumulative_transaction_costs
                ):
                    raise ValueError("Open and closed episode attribution does not reconcile.")
                out.update(
                    open_realized_net_pnl=valid(open_pnl),
                    closed_realized_net_pnl=valid(closed_pnl),
                    open_transaction_charges=valid(open_fees),
                    closed_transaction_charges=valid(closed_fees),
                )
                pos = [v for v in closed if v > 0]
                neg = [v for v in closed if v < 0]
                na = absent("not_applicable", "no_qualifying_episodes")
                n = len(closed)
                gains, losses = sum(pos, ZERO), sum(neg, ZERO)
                aw, al = (mean(pos) if pos else ZERO), (mean(neg) if neg else ZERO)
                streaks = [(k, len(list(g))) for k, g in groupby((v > 0) - (v < 0) for v in closed)]
                out.update(
                    completed=valid(n),
                    wins=valid(len(pos)),
                    losses=valid(len(neg)),
                    break_even=valid(n - len(pos) - len(neg)),
                    win_rate=valid(Decimal(len(pos)) / n) if n else na,
                    loss_rate=valid(Decimal(len(neg)) / n) if n else na,
                    average_win=valid(aw) if pos else na,
                    average_loss=valid(al) if neg else na,
                    largest_win=valid(max(pos)) if pos else na,
                    largest_loss=valid(min(neg)) if neg else na,
                    gross_profit=valid(gains),
                    gross_loss=valid(losses),
                    profit_factor=ratio(gains, -losses, "no_losing_pnl") if n else na,
                    expectancy=valid(mean(closed)) if n else na,
                    payoff_ratio=ratio(aw, -al, "no_losing_episode") if pos else na,
                    average_holding_seconds=valid(mean(durations)) if n else na,
                    longest_win_streak=valid(max((v for k, v in streaks if k == 1), default=0)),
                    longest_loss_streak=valid(max((v for k, v in streaks if k == -1), default=0)),
                )
                average_fees = valid(mean(charges)) if n else na
    components = (
        "brokerage",
        "stt",
        "exchange_charges",
        "sebi_charges",
        "gst",
        "stamp_duty",
        "dp_charges",
        "additional_charges",
    )
    amounts = {k: getattr(acct, "cumulative_" + k) for k in components}
    fees = acct.cumulative_transaction_costs
    if sum(amounts.values(), ZERO) != fees:
        raise ValueError("Fee components disagree with total charges.")
    traded = (
        valid(buy.value + sell.value)
        if buy.value is not None and sell.value is not None
        else missing
    )
    snap = acct.final_equity_snapshot
    gross = snap.gross_realized_pnl + (snap.gross_unrealized_pnl or ZERO)
    costs = CostMetrics.model_validate(
        {
            **{k: valid(v) for k, v in amounts.items()},
            "transaction_costs": valid(fees),
            "average_per_fill": valid(fees / acct.cost_breakdowns_count)
            if acct.cost_breakdowns_count
            else absent("not_applicable", "no_fills"),
            "average_per_completed_trade": average_fees,
            "traded_notional": traded,
            "costs_to_notional": ratio(fees, traded.value, "zero_turnover")
            if traded.value is not None
            else missing,
            "costs_to_capital": ratio(fees, acct.initial_capital, "zero_initial_capital"),
            "costs_to_gross_profit": valid(fees / gross)
            if gross > 0
            else absent("not_applicable", "nonpositive_gross_trading_pnl"),
            "slippage_attribution": valid(acct.cumulative_slippage_attribution),
        }
    )
    return TradeMetrics.model_validate(out), costs, buy, sell
