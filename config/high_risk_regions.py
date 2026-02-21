"""
config/high_risk_regions.py

List of high-risk locations used by the Risk Scorer.
If any of these appear in article's `locations` field (case-insensitive),
the risk score gets a +0.05 boost.

Maintainable list — add/remove regions as the threat landscape changes.
"""

HIGH_RISK_REGIONS: set[str] = {
    # Middle East
    "Gaza", "West Bank", "Baghdad", "Kabul", "Beirut", "Damascus", "Aden",
    # South Asia
    "Karachi", "Lahore", "Islamabad", "Dhaka", "Colombo",
    # Africa
    "Mogadishu", "Tripoli", "Khartoum", "Kinshasa", "Bamako", "Niamey",
    # Eastern Europe / Caucasus
    "Kyiv", "Kharkiv", "Donetsk", "Mariupol", "Tbilisi",
    # Southeast Asia
    "Yangon", "Mandalay", "Kabul",
    # Latin America
    "Tijuana", "Culiacan", "Ciudad Juarez",
}

# Lowercase version for fast case-insensitive lookup
HIGH_RISK_REGIONS_LOWER: set[str] = {r.lower() for r in HIGH_RISK_REGIONS}


def is_high_risk_location(locations: list[str]) -> bool:
    """Return True if any location in the list matches a known high-risk region."""
    return any(loc.lower() in HIGH_RISK_REGIONS_LOWER for loc in locations)
