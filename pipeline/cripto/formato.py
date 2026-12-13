def numero_br(valor) -> str:
    """1234.5 -> '1.234,50'. None vira '-' (indicador ainda sem histórico)."""
    if valor is None:
        return "-"
    return f"{valor:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")
