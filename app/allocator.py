"""Fulfilment-node selection.

Objective (lexicographic): (1) fewest shipments, (2) shortest total distance, where a
shipment is one node used and its distance is counted once per shipment.

This is a weighted set-multicover problem (NP-hard in general). We solve it with an
*anytime branch-and-bound* that is seeded with two greedy incumbents, so the answer is
never worse than greedy, and is proven optimal whenever the search finishes inside its
bound (max node expansions AND wall-clock budget). The module is pure: no I/O, no DB.

    demand : {sku: qty}
    stock  : {node: {sku: free_online_units}}   (already net of safety, holds and sales)
    dist   : {node: km from ship-to}
"""
from __future__ import annotations

import math
import time
from dataclasses import dataclass, field
from typing import Optional

Demand = dict[str, int]
Stock = dict[str, dict[str, int]]
Dist = dict[str, float]

INF = math.inf


@dataclass
class Plan:
    assignment: dict[str, dict[str, int]]  # node -> sku -> qty
    distance_km: float
    source: str = "branch_and_bound"

    @property
    def shipments(self) -> int:
        return len(self.assignment)

    @property
    def cost(self) -> tuple[int, float]:
        return (self.shipments, round(self.distance_km, 6))

    @property
    def nodes(self) -> list[str]:
        return sorted(self.assignment)

    def to_dict(self, dist: Optional[Dist] = None) -> dict:
        ships = []
        for node in sorted(self.assignment, key=lambda n: ((dist or {}).get(n, 0.0), n)):
            ships.append({
                "node": node,
                "distance_km": round((dist or {}).get(node, 0.0), 3),
                "lines": [{"sku": s, "qty": q} for s, q in sorted(self.assignment[node].items())],
            })
        return {"shipments": self.shipments, "total_distance_km": round(self.distance_km, 3),
                "source": self.source, "nodes": ships}


@dataclass
class SearchStats:
    candidates: int = 0
    expanded: int = 0
    pruned_by_bound: int = 0
    pruned_duplicate: int = 0
    improvements: int = 0
    budget_exhausted: bool = False
    proven_optimal: bool = False
    elapsed_ms: float = 0.0
    max_expansions: int = 0
    time_budget_ms: float = 0.0
    trail: list = field(default_factory=list)  # incumbent improvements, for the explain API

    def to_dict(self) -> dict:
        return {k: (round(v, 3) if isinstance(v, float) else v) for k, v in self.__dict__.items()}


def _better(a: tuple[int, float], b: tuple[int, float]) -> bool:
    return a[0] < b[0] or (a[0] == b[0] and a[1] < b[1] - 1e-9)


def plan_from_nodes(nodes, demand: Demand, stock: Stock, dist: Dist, source: str) -> Optional[Plan]:
    """Fill each SKU from the chosen nodes, nearest first. Unused nodes are dropped."""
    order = sorted(nodes, key=lambda n: (dist[n], n))
    assignment: dict[str, dict[str, int]] = {}
    for sku, need in sorted(demand.items()):
        rem = need
        for n in order:
            if rem == 0:
                break
            take = min(stock.get(n, {}).get(sku, 0), rem)
            if take > 0:
                assignment.setdefault(n, {})[sku] = assignment.get(n, {}).get(sku, 0) + take
                rem -= take
        if rem > 0:
            return None
    return Plan(assignment, sum(dist[n] for n in assignment), source)


def greedy_nearest_per_line(demand: Demand, stock: Stock, dist: Dist) -> Optional[Plan]:
    """The naive baseline: each line independently goes to the nearest node that can ship it
    whole (splitting nearest-first only when no single node can)."""
    remaining = {n: dict(s) for n, s in stock.items()}
    assignment: dict[str, dict[str, int]] = {}
    for sku, need in sorted(demand.items()):
        cands = sorted((n for n in remaining if remaining[n].get(sku, 0) > 0), key=lambda n: (dist[n], n))
        whole = [n for n in cands if remaining[n][sku] >= need]
        order = whole[:1] if whole else cands
        rem = need
        for n in order:
            take = min(remaining[n][sku], rem)
            remaining[n][sku] -= take
            assignment.setdefault(n, {})[sku] = assignment.get(n, {}).get(sku, 0) + take
            rem -= take
            if rem == 0:
                break
        if rem > 0:
            return None
    return Plan(assignment, sum(dist[n] for n in assignment), "greedy_nearest_per_line")


def greedy_max_cover(demand: Demand, stock: Stock, dist: Dist) -> Optional[Plan]:
    """Classic set-cover greedy: repeatedly take the node covering the most outstanding units
    (ties -> nearer). Used only as a second incumbent for the branch-and-bound."""
    need = dict(demand)
    chosen: list[str] = []
    while any(q > 0 for q in need.values()):
        best, best_key = None, None
        for n, s in stock.items():
            if n in chosen:
                continue
            cover = sum(min(s.get(k, 0), q) for k, q in need.items() if q > 0)
            if cover == 0:
                continue
            key = (-cover, dist[n], n)
            if best_key is None or key < best_key:
                best, best_key = n, key
        if best is None:
            return None
        chosen.append(best)
        for k in need:
            need[k] = max(0, need[k] - stock[best].get(k, 0))
    return plan_from_nodes(chosen, demand, stock, dist, "greedy_max_cover")


def optimise(demand: Demand, stock: Stock, dist: Dist, *, max_expansions: int = 20000,
             time_budget_ms: float = 50.0) -> tuple[Optional[Plan], SearchStats]:
    """Anytime branch-and-bound for fewest shipments, then shortest distance.

    Branching rule (Knuth's 'most constrained column'): pick the uncovered SKU with the fewest
    candidate nodes and branch on which of those nodes joins the set. Every feasible completion
    must contain one of them, so the search is complete. Sub-trees depend only on the chosen
    *set*, so visited sets are memoised. Bounds:
      * shipments LB = max over uncovered SKUs of the min number of remaining nodes whose
        largest free quantities reach the outstanding need;
      * distance LB  = current distance + the LB-many smallest remaining node distances.
    """
    stats = SearchStats(max_expansions=max_expansions, time_budget_ms=time_budget_ms)
    t0 = time.perf_counter()
    demand = {s: q for s, q in demand.items() if q > 0}
    if not demand:
        stats.proven_optimal = True
        return Plan({}, 0.0), stats

    cand = sorted((n for n, s in stock.items() if any(s.get(k, 0) > 0 for k in demand)),
                  key=lambda n: (dist[n], n))
    stats.candidates = len(cand)
    for sku, q in demand.items():
        if sum(stock[n].get(sku, 0) for n in cand) < q:
            stats.proven_optimal = True
            stats.elapsed_ms = (time.perf_counter() - t0) * 1000
            return None, stats  # infeasible: genuinely out of stock

    by_sku = {k: [n for n in cand if stock[n].get(k, 0) > 0] for k in demand}

    best: Optional[Plan] = None
    for p in (greedy_nearest_per_line(demand, stock, dist), greedy_max_cover(demand, stock, dist)):
        if p and (best is None or _better(p.cost, best.cost)):
            best = p
    if best:
        stats.trail.append({"source": best.source, "shipments": best.shipments,
                            "distance_km": round(best.distance_km, 3), "nodes": best.nodes})

    deadline = t0 + time_budget_ms / 1000.0
    seen: set[frozenset] = set()

    def shipments_lb(need: dict[str, int], chosen: set[str]) -> float:
        lb = 0
        for k, q in need.items():
            if q <= 0:
                continue
            frees = sorted((stock[n][k] for n in by_sku[k] if n not in chosen), reverse=True)
            acc, cnt = 0, 0
            for f in frees:
                acc += f
                cnt += 1
                if acc >= q:
                    break
            if acc < q:
                return INF
            lb = max(lb, cnt)
        return lb

    def dfs(chosen: list[str], chosen_set: set[str], need: dict[str, int], d: float) -> None:
        nonlocal best
        if stats.expanded >= max_expansions or time.perf_counter() > deadline:
            stats.budget_exhausted = True
            return
        stats.expanded += 1

        if all(q <= 0 for q in need.values()):
            plan = plan_from_nodes(chosen, demand, stock, dist, "branch_and_bound")
            if plan and (best is None or _better(plan.cost, best.cost)):
                best = plan
                stats.improvements += 1
                stats.trail.append({"source": "branch_and_bound", "shipments": plan.shipments,
                                    "distance_km": round(plan.distance_km, 3), "nodes": plan.nodes})
            return

        lb = shipments_lb(need, chosen_set)
        if lb == INF:
            stats.pruned_by_bound += 1
            return
        lb = int(lb)
        rest = [dist[n] for n in cand if n not in chosen_set][:lb]  # cand is distance-sorted
        bound = (len(chosen) + lb, round(d + sum(rest), 6))
        if best is not None and not _better(bound, best.cost):
            stats.pruned_by_bound += 1
            return

        uncovered = [k for k, q in need.items() if q > 0]
        pivot = min(uncovered, key=lambda k: (sum(1 for n in by_sku[k] if n not in chosen_set), k))
        options = [n for n in by_sku[pivot] if n not in chosen_set]
        options.sort(key=lambda n: (-sum(min(stock[n].get(k, 0), q) for k, q in need.items() if q > 0),
                                    dist[n], n))
        for n in options:
            key = frozenset(chosen_set | {n})
            if key in seen:
                stats.pruned_duplicate += 1
                continue
            seen.add(key)
            new_need = {k: max(0, q - stock[n].get(k, 0)) for k, q in need.items()}
            chosen.append(n)
            chosen_set.add(n)
            dfs(chosen, chosen_set, new_need, d + dist[n])
            chosen.pop()
            chosen_set.discard(n)
            if stats.budget_exhausted:
                return

    dfs([], set(), dict(demand), 0.0)
    stats.proven_optimal = not stats.budget_exhausted
    stats.elapsed_ms = (time.perf_counter() - t0) * 1000
    return best, stats


def explain(demand: Demand, stock: Stock, dist: Dist, plan: Optional[Plan], stats: SearchStats,
            *, safety_note: Optional[dict] = None) -> dict:
    """Human-readable 'why this node' report (Level 3: allocation explanation API)."""
    greedy = greedy_nearest_per_line(demand, stock, dist)
    out: dict = {
        "objective": "minimise (shipments, total_distance_km) lexicographically",
        "demand": [{"sku": s, "qty": q} for s, q in sorted(demand.items())],
        "search": stats.to_dict(),
        "greedy_baseline": greedy.to_dict(dist) if greedy else None,
        "chosen": plan.to_dict(dist) if plan else None,
    }
    if plan is None:
        out["summary"] = "No feasible plan: online-sellable stock (after safety stock and holds) is insufficient."
        return out

    why = []
    for node in sorted(plan.assignment, key=lambda n: (dist[n], n)):
        skus = sorted(plan.assignment[node])
        nearer = sorted({m for s in skus for m in stock if stock[m].get(s, 0) > 0
                         and dist[m] < dist[node] and m not in plan.assignment},
                        key=lambda m: (dist[m], m))[:3]
        reason = (f"{node} ({dist[node]:.1f} km) ships {', '.join(f'{s}x{plan.assignment[node][s]}' for s in skus)}.")
        if nearer:
            reason += (" Nearer nodes " + ", ".join(f"{m} ({dist[m]:.1f} km)" for m in nearer)
                       + " hold some of these SKUs but using them cannot reduce the shipment count"
                       + (" or total distance" if plan.shipments > 1 else "") + ".")
        else:
            reason += " No nearer node holds these SKUs."
        why.append({"node": node, "reason": reason})
    out["why_each_node"] = why

    rejected = []
    for n in sorted(stock, key=lambda m: (dist[m], m)):
        if n in plan.assignment or not any(stock[n].get(s, 0) > 0 for s in demand):
            continue
        has = {s: stock[n].get(s, 0) for s in demand if stock[n].get(s, 0) > 0}
        missing = [s for s in demand if stock[n].get(s, 0) < demand[s]]
        rejected.append({"node": n, "distance_km": round(dist[n], 3), "free_online": has,
                         "reason": ("cannot ship " + ", ".join(missing) + " in full; adding it would add a shipment")
                         if missing else "could ship everything but is farther than the chosen plan"})
        if len(rejected) >= 5:
            break
    out["rejected_candidates"] = rejected
    if safety_note:
        out["safety_stock_excluded"] = safety_note

    g = f"{greedy.shipments} shipment(s), {greedy.distance_km:.1f} km via {'+'.join(greedy.nodes)}" if greedy else "n/a"
    verdict = "proven optimal" if stats.proven_optimal else \
        f"best found within bound ({stats.max_expansions} expansions / {stats.time_budget_ms} ms)"
    out["summary"] = (f"Chose {plan.shipments} shipment(s), {plan.distance_km:.1f} km via {'+'.join(plan.nodes)} "
                      f"({verdict}; {stats.expanded} expansions in {stats.elapsed_ms:.2f} ms). "
                      f"Nearest-node-per-line greedy would give {g}.")
    return out
