"""Stockroom's seed data: the products, the flash sale and the customers.

Everything here is fictional. Prices are in Canadian dollars, stored in cents.
Customer email addresses use example.com.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Product:
    sku: str
    name: str
    description: str
    price_cents: int
    stock: int


@dataclass(frozen=True)
class FlashSale:
    sku: str
    quantity: int  # how many units the sale offers
    per_customer_limit: int  # how many one customer may buy


@dataclass(frozen=True)
class Customer:
    email: str
    name: str
    city: str
    province: str


PRODUCTS = [
    Product(
        "PARKA-NL",
        "Northern Lights Parka",
        "A down-filled parka with a fleece-lined hood, rated for -30 °C. "
        "Flash sale: one per customer while the sale lasts.",
        34900,
        20,
    ),
    Product(
        "TOQUE-RED",
        "Red Knit Toque",
        "A ribbed wool-blend toque with a folded cuff, in bright red.",
        2400,
        120,
    ),
    Product(
        "MITTS-WOOL",
        "Wool-Lined Mittens",
        "Leather mittens with a removable wool lining.",
        3800,
        60,
    ),
    Product(
        "BOOTS-WP",
        "Waterproof Winter Boots",
        "Insulated boots with a felt liner and a grippy sole for icy sidewalks.",
        18900,
        35,
    ),
    Product(
        "SYRUP-1L",
        "Maple Syrup, 1 L",
        "Amber maple syrup with a rich taste, in a glass bottle.",
        2750,
        80,
    ),
    Product(
        "MUG-ENAMEL",
        "Enamel Camp Mug",
        "A white enamel mug with a navy rim. Holds 350 mL.",
        1900,
        75,
    ),
    Product(
        "PADDLE-CHERRY",
        "Cherry Canoe Paddle",
        "A hand-finished cherry paddle for lakes and slow rivers.",
        12900,
        12,
    ),
    Product(
        "SOCKS-MERINO",
        "Merino Hiking Socks",
        "Cushioned merino socks that stay warm when wet. Two pairs.",
        2200,
        150,
    ),
    Product(
        "BOTTLE-750",
        "Insulated Bottle, 750 mL",
        "Keeps tea hot for twelve hours on the coldest commute.",
        3400,
        40,
    ),
    Product(
        "BLANKET-STRIPE",
        "Striped Wool Blanket",
        "A heavy wool blanket in green, red, yellow and indigo stripes.",
        15900,
        8,
    ),
    Product(
        "STICK-JR", "Junior Hockey Stick", "A lightweight stick for players aged 8 to 12.", 5900, 30
    ),
    Product(
        "SHOVEL-ERGO",
        "Ergonomic Snow Shovel",
        "A bent-handle shovel that saves your back after a big snowfall.",
        4500,
        25,
    ),
]

# The Northern Lights Parka is the flash-sale item. The sale offers a fixed number of
# parkas, and checkout counts the parkas already ordered to decide whether any are left.
FLASH_SALES = [FlashSale("PARKA-NL", quantity=20, per_customer_limit=1)]

CUSTOMERS = [
    Customer("maya.tremblay@example.com", "Maya Tremblay", "Montréal", "QC"),
    Customer("liam.chen@example.com", "Liam Chen", "Vancouver", "BC"),
    Customer("priya.sharma@example.com", "Priya Sharma", "Toronto", "ON"),
    Customer("noah.wilson@example.com", "Noah Wilson", "Halifax", "NS"),
    Customer("amelie.gagnon@example.com", "Amélie Gagnon", "Québec City", "QC"),
    Customer("ethan.macdonald@example.com", "Ethan MacDonald", "Charlottetown", "PE"),
    Customer("sofia.rossi@example.com", "Sofia Rossi", "Calgary", "AB"),
    Customer("daniel.okafor@example.com", "Daniel Okafor", "Winnipeg", "MB"),
    Customer("hannah.thompson@example.com", "Hannah Thompson", "Saskatoon", "SK"),
    Customer("jacob.martin@example.com", "Jacob Martin", "St. John's", "NL"),
    Customer("zara.ahmed@example.com", "Zara Ahmed", "Ottawa", "ON"),
    Customer("owen.fraser@example.com", "Owen Fraser", "Whitehorse", "YT"),
]

# Extra shoppers for flash-sale load runs: shopper001@example.com to shopper300@example.com.
LOAD_SHOPPERS = 300
_CITIES = [(c.city, c.province) for c in CUSTOMERS]


def load_shoppers() -> list[Customer]:
    shoppers = []
    for n in range(1, LOAD_SHOPPERS + 1):
        city, province = _CITIES[n % len(_CITIES)]
        shoppers.append(Customer(f"shopper{n:03d}@example.com", f"Shopper {n:03d}", city, province))
    return shoppers
