"""Pure tests of the allocation search: optimality vs brute force, never-worse-than-greedy,
bounded cost, and split-shipment rate on a generated test set."""
from __future__ import annotations

import itertools
import random

from hypothesis import given, settings, strategies as st

from app.allocator import greedy_nearest_per_line, optimise, plan_from_nodes, explain


def brute_force(demand, stock, dist):
    """Exhaustive reference: the cheapest feasible node subset, smallest subsets first."""
    nodes = sorted(stock)
    for k in range(1, len(nodes) + 1):
        best = None
        for combo in itertools.combinations(nodes, k):
            if all(sum(stock[n].get(s, 0) for n in combo) >= q for s, q in demand.items()):
                d = sum(dist[n] for n in combo)
                if best is None or d < best - 1e-9:
                    best = d
        if best is not None:
            return (k, round(best, 6))
    return None


def assert_valid(plan, demand, stock):
    for node, lines in plan.assignment.items():
        for s, q in lines.items():
            assert 0 < q <= stock[node][s], "assigned more than the node has free"
    for s, q in demand.items():
        assert sum(l.get(s, 0) for l in plan.assignment.values()) == q, "demand not met exactly"


def test_worked_example_fewest_shipments_beats_greedy():
    stock = {"W1": {"A": 10, "B": 10}, "S7": {"C": 10}, "W2": {"A": 10, "B": 10, "C": 10}}
    dist = {"W1": 10.0, "S7": 5.0, "W2": 40.0}
    demand = {"A": 1, "B": 1, "C": 1}
    plan, stats = optimise(demand, stock, dist)
    assert plan.nodes == ["W2"] and plan.shipments == 1
    greedy = greedy_nearest_per_line(demand, stock, dist)
    assert sorted(greedy.nodes) == ["S7", "W1"]  # the problem statement's "wrong" answer
    assert stats.proven_optimal
    rep = explain(demand, stock, dist, plan, stats)
    assert rep["chosen"]["shipments"] == 1 and rep["greedy_baseline"]["shipments"] == 2
    assert "W2" in rep["summary"]


def test_distance_breaks_ties_between_equal_shipment_counts():
    stock = {"FAR": {"A": 5}, "NEAR": {"A": 5}}
    plan, _ = optimise({"A": 2}, stock, {"FAR": 50.0, "NEAR": 3.0})
    assert plan.nodes == ["NEAR"]


def test_line_split_when_no_single_node_has_quantity():
    stock = {"X": {"A": 2}, "Y": {"A": 2}, "Z": {"A": 1}}
    plan, _ = optimise({"A": 4}, stock, {"X": 1.0, "Y": 2.0, "Z": 0.5})
    assert plan.shipments == 2 and set(plan.nodes) == {"X", "Y"}
    assert_valid(plan, {"A": 4}, stock)


def test_infeasible_returns_none():
    plan, stats = optimise({"A": 3}, {"X": {"A": 2}}, {"X": 1.0})
    assert plan is None and stats.proven_optimal


@settings(max_examples=300, deadline=None)
@given(st.data())
def test_branch_and_bound_matches_brute_force(data):
    n_nodes = data.draw(st.integers(1, 7))
    skus = [f"S{i}" for i in range(data.draw(st.integers(1, 4)))]
    stock, dist = {}, {}
    for i in range(n_nodes):
        node = f"N{i}"
        dist[node] = data.draw(st.floats(0.5, 100, allow_nan=False))
        stock[node] = {s: data.draw(st.integers(0, 3)) for s in skus}
    demand = {s: data.draw(st.integers(1, 3)) for s in data.draw(st.lists(st.sampled_from(skus), min_size=1, unique=True))}
    plan, stats = optimise(demand, stock, dist)
    ref = brute_force(demand, stock, dist)
    if ref is None:
        assert plan is None
        return
    assert plan is not None and stats.proven_optimal
    assert plan.cost == ref, f"B&B {plan.cost} != brute force {ref}"
    assert_valid(plan, demand, stock)
    greedy = greedy_nearest_per_line(demand, stock, dist)
    if greedy:
        assert not (greedy.cost < plan.cost), "B&B must never lose to greedy"


def test_search_bound_is_respected_and_still_returns_a_plan():
    rng = random.Random(3)
    nodes = [f"N{i}" for i in range(205)]
    skus = [f"S{j}" for j in range(12)]
    stock = {n: {s: rng.choice([0, 0, 0, 1, 2]) for s in skus} for n in nodes}
    dist = {n: rng.uniform(1, 60) for n in nodes}
    demand = {s: 1 for s in skus}
    plan, stats = optimise(demand, stock, dist, max_expansions=40, time_budget_ms=1000)
    assert stats.expanded <= 40 and stats.budget_exhausted and not stats.proven_optimal
    greedy = greedy_nearest_per_line(demand, stock, dist)
    assert plan is not None and not (greedy.cost < plan.cost)  # anytime: >= incumbent quality
    _, timed = optimise(demand, stock, dist, max_expansions=10**9, time_budget_ms=5)
    assert timed.elapsed_ms < 100  # wall-clock budget honoured (generous slack for CI noise)


def generated_allocation_set(n: int = 400, seed: int = 11):
    """Flash-sale-shaped instances: 5 warehouses + 40 stores, sparse store stock, 2-4 line orders."""
    rng = random.Random(seed)
    for _ in range(n):
        nodes = [f"W{i}" for i in range(5)] + [f"S{i}" for i in range(40)]
        skus = [f"K{j}" for j in range(15)]
        stock, dist = {}, {}
        for node in nodes:
            dist[node] = rng.uniform(20, 45) if node[0] == "W" else rng.uniform(1, 30)
            dense = node[0] == "W"
            stock[node] = {s: rng.randint(1, 6) for s in skus if rng.random() < (0.45 if dense else 0.08)}
        demand = {s: rng.choice([1, 1, 2]) for s in rng.sample(skus, rng.randint(2, 4))}
        yield demand, stock, dist


def test_split_shipment_rate_strictly_below_greedy_on_generated_set():
    g_split = b_split = g_ship = b_ship = total = 0
    for demand, stock, dist in generated_allocation_set():
        greedy = greedy_nearest_per_line(demand, stock, dist)
        plan, _ = optimise(demand, stock, dist)
        if greedy is None:
            assert plan is None
            continue
        total += 1
        g_split += greedy.shipments > 1
        b_split += plan.shipments > 1
        g_ship += greedy.shipments
        b_ship += plan.shipments
        assert plan.shipments <= greedy.shipments
    print(f"\nsplit-shipment rate: greedy={g_split / total:.1%} bnb={b_split / total:.1%}; "
          f"avg shipments greedy={g_ship / total:.2f} bnb={b_ship / total:.2f} over {total} orders")
    assert b_split < g_split


def test_plan_from_nodes_drops_unneeded_nodes():
    stock = {"A": {"x": 1}, "B": {"x": 1}}
    plan = plan_from_nodes(["A", "B"], {"x": 1}, stock, {"A": 1.0, "B": 2.0}, "t")
    assert plan.nodes == ["A"]
