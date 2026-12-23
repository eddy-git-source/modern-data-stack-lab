"""Static reference data. All names are fictional; email domains use reserved example.* names."""

FIRST_NAMES = (
    "Alice", "Bruno", "Camille", "David", "Emma", "Florian", "Gabrielle", "Hugo", "Ines", "Jules",
    "Karine", "Louis", "Manon", "Nathan", "Oceane", "Paul", "Quentin", "Rose", "Samuel", "Tess",
    "Ugo", "Valentine", "William", "Yasmine", "Zoe", "Adam", "Chloe", "Enzo", "Lea", "Noah",
    "Sarah", "Lucas", "Jade", "Mathis", "Lina", "Theo", "Eva", "Tom", "Anna", "Nina",
)  # fmt: skip

LAST_NAMES = (
    "Martin", "Bernard", "Thomas", "Petit", "Robert", "Richard", "Durand", "Dubois", "Moreau",
    "Laurent", "Simon", "Michel", "Lefebvre", "Leroy", "Roux", "David", "Bertrand", "Morel",
    "Fournier", "Girard", "Bonnet", "Dupont", "Lambert", "Fontaine", "Rousseau", "Vincent",
    "Muller", "Lefevre", "Faure", "Andre", "Mercier", "Blanc", "Guerin", "Boyer", "Garnier",
    "Chevalier", "Francois", "Legrand", "Gauthier", "Garcia",
)  # fmt: skip

# (city, postal code, ISO country code)
CITIES = (
    ("Paris", "75011", "FR"), ("Lyon", "69003", "FR"), ("Marseille", "13006", "FR"),
    ("Toulouse", "31000", "FR"), ("Nice", "06000", "FR"), ("Nantes", "44000", "FR"),
    ("Strasbourg", "67000", "FR"), ("Montpellier", "34000", "FR"), ("Bordeaux", "33000", "FR"),
    ("Lille", "59000", "FR"), ("Rennes", "35000", "FR"), ("Grenoble", "38000", "FR"),
    ("Bruxelles", "1000", "BE"), ("Geneve", "1201", "CH"), ("Luxembourg", "1111", "LU"),
    ("Madrid", "28001", "ES"), ("Milano", "20121", "IT"), ("Berlin", "10115", "DE"),
)  # fmt: skip

STREETS = (
    "rue de la Paix",
    "avenue des Tilleuls",
    "boulevard du Port",
    "rue des Ecoles",
    "place du Marche",
    "chemin des Vignes",
    "rue du Moulin",
    "allee des Chenes",
    "rue Victor Hugo",
    "avenue de la Gare",
    "impasse des Lilas",
    "quai des Brumes",
)

SEGMENTS = ("retail", "premium", "private", "small_business")
SEGMENT_WEIGHTS = (0.78, 0.15, 0.02, 0.05)

KYC_STATUSES = ("verified", "pending", "expired")
KYC_WEIGHTS = (0.93, 0.04, 0.03)

ACCOUNT_TYPES = ("current", "savings", "business")
ACCOUNT_TYPE_WEIGHTS = (0.62, 0.33, 0.05)

# Currency, weight for account currency, approximate units per EUR (amount scaling, fx seed).
CURRENCIES = ("EUR", "USD", "GBP", "CHF", "JPY")
CURRENCY_WEIGHTS = (0.90, 0.04, 0.03, 0.02, 0.01)
UNITS_PER_EUR = (1.0, 1.08, 0.85, 0.95, 160.0)

# (name, category, lognormal mu, sigma) — fictional merchants.
MERCHANTS = (
    ("Marche Central", "grocery", 3.4, 0.7),
    ("Epicerie du Coin", "grocery", 2.8, 0.6),
    ("Cafe du Port", "restaurant", 3.0, 0.5),
    ("Bistrot des Halles", "restaurant", 3.5, 0.5),
    ("Station Horizon", "fuel", 4.0, 0.4),
    ("Voyages Azur", "travel", 6.0, 0.8),
    ("Hotel Belle Vue", "travel", 5.2, 0.6),
    ("ShopNet", "online_retail", 3.8, 1.0),
    ("Librairie Plume", "leisure", 3.0, 0.5),
    ("Cinema Lumiere", "leisure", 2.7, 0.3),
    ("Pharmacie Verte", "health", 3.0, 0.6),
    ("ElecPro", "electronics", 5.0, 0.9),
)

# (type, probability, sign, lognormal mu, sigma)
TRANSACTION_TYPES = (
    ("card_payment", 0.55, -1, 0.0, 0.0),  # amount driven by the merchant
    ("atm_withdrawal", 0.07, -1, 4.1, 0.5),
    ("transfer_out", 0.10, -1, 5.7, 1.0),
    ("transfer_in", 0.08, 1, 5.7, 1.0),
    ("direct_debit", 0.10, -1, 4.4, 0.7),
    ("salary", 0.04, 1, 7.8, 0.3),
    ("fee", 0.04, -1, 1.6, 0.5),
    ("interest", 0.02, 1, 1.1, 0.8),
)

DIRECT_DEBIT_CREDITORS = ("Energie Plus", "TelcoNet", "Assur Habitat", "Eau Claire")

CHANNELS = ("mobile", "web", "branch", "pos", "atm")

LANGUAGES = ("fr", "en", "de", "es", "it")
LANGUAGE_WEIGHTS = (0.80, 0.08, 0.05, 0.04, 0.03)

LOAN_PRODUCTS = ("mortgage", "consumer", "auto", "business")
LOAN_WEIGHTS = (0.35, 0.40, 0.18, 0.07)
LOAN_PRINCIPAL_MU = (12.2, 9.2, 9.8, 11.0)
LOAN_TERM_MONTHS = (240, 48, 60, 84)

BANK_CODE = 99_001  # fictional bank code used for the bank's own IBANs
