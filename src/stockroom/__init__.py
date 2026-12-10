"""Stockroom: a fictional Canadian online store that runs flash sales."""


def money(cents: int) -> str:
    """Formats Canadian dollars the way the store shows them: 34900 -> '$349.00'."""
    sign = "-" if cents < 0 else ""
    dollars, rest = divmod(abs(cents), 100)
    return f"{sign}${dollars:,}.{rest:02d}"
