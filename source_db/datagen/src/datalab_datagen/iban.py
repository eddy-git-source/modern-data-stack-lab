"""IBAN helpers (ISO 13616 mod-97 check digits) and French BBAN construction."""


def _to_digits(text: str) -> str:
    return "".join(str(int(char, 36)) for char in text)


def iban_check_digits(country: str, bban: str) -> str:
    remainder = int(_to_digits(bban + country + "00")) % 97
    return f"{98 - remainder:02d}"


def make_iban(country: str, bban: str) -> str:
    return country + iban_check_digits(country, bban) + bban


def is_valid_iban(iban: str) -> bool:
    compact = iban.replace(" ", "").upper()
    if len(compact) < 5 or not compact.isalnum():
        return False
    rearranged = compact[4:] + compact[:4]
    return int(_to_digits(rearranged)) % 97 == 1


def rib_key(bank_code: int, branch_code: int, account_number: int) -> int:
    return 97 - (89 * bank_code + 15 * branch_code + 3 * account_number) % 97


def french_bban(bank_code: int, branch_code: int, account_number: int) -> str:
    key = rib_key(bank_code, branch_code, account_number)
    return f"{bank_code:05d}{branch_code:05d}{account_number:011d}{key:02d}"


def french_iban(bank_code: int, branch_code: int, account_number: int) -> str:
    return make_iban("FR", french_bban(bank_code, branch_code, account_number))
