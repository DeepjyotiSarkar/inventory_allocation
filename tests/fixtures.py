"""Small hand-built scenarios that mirror the problem's worked examples."""
from app.seed import node_at_km


def sku(name: str, price: int = 100_000) -> dict:
    return {"sku": name, "price_minor": price}


def cell(s: str, node: str, total: int, safety: int = 0) -> dict:
    return {"sku": s, "node_id": node, "total": total, "safety": safety}


def fewest_shipments() -> dict:
    """W1 (10 km) has A,B; store S7 (5 km) has C; W2 (40 km) has A,B,C."""
    return {"nodes": [node_at_km("W1", 10), node_at_km("S7", 5, "STORE"), node_at_km("W2", 40)],
            "skus": [sku("A"), sku("B"), sku("C")],
            "stock": [cell("A", "W1", 10), cell("B", "W1", 10), cell("C", "S7", 10),
                      cell("A", "W2", 10), cell("B", "W2", 10), cell("C", "W2", 10)]}


def single(s: str = "A", total: int = 10, node: str = "W1", km: float = 10, safety: int = 0) -> dict:
    return {"nodes": [node_at_km(node, km)], "skus": [sku(s)], "stock": [cell(s, node, total, safety)]}


def safety_stock() -> dict:
    """S7 (5 km) has 3 units of A with safety 2 -> 1 sellable online; W1 (30 km) has 10."""
    return {"nodes": [node_at_km("S7", 5, "STORE"), node_at_km("W1", 30)],
            "skus": [sku("A")],
            "stock": [cell("A", "S7", 3, safety=2), cell("A", "W1", 10)]}


def multi_sku(n_skus: int = 3, per_node: int = 10, nodes: int = 4) -> dict:
    ns = [node_at_km(f"N{i}", 5 + 7 * i) for i in range(nodes)]
    ss = [sku(f"K{j}", 50_000 + j * 1000) for j in range(n_skus)]
    st = [cell(f"K{j}", f"N{i}", per_node) for i in range(nodes) for j in range(n_skus)]
    return {"nodes": ns, "skus": ss, "stock": st}
