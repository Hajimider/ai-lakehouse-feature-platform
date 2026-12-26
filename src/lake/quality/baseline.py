"""Frozen pre-approved baselines and previous-snapshot baseline resolution."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any

from lake.contracts import (
    DEMO_TOP10_PROB,
    DEMO_TOP10_ZONES,
    DEMO_TOTAL_ROWS,
    FULL_BASELINE_ROWS,
    ZONE_MAX,
    ZONE_MIN,
)

# Pre-approved frozen NYC TLC 2024 Q1 266-bucket zone counts (aggregated baseline only)
FULL_Q1_2024_ZONE_COUNTS: dict[int, int] = {
    1: 954, 2: 14, 3: 350, 4: 15879, 5: 1, 6: 69, 7: 5823, 8: 23, 9: 170, 10: 3290,
    11: 227, 12: 2994, 13: 54353, 14: 1297, 15: 161, 16: 221, 17: 2160, 18: 558, 19: 355, 20: 397,
    21: 429, 22: 564, 23: 18, 24: 24839, 25: 4282, 26: 748, 27: 16, 28: 1300, 29: 635, 30: 18,
    31: 50, 32: 452, 33: 5167, 34: 278, 35: 2039, 36: 1107, 37: 2164, 38: 484, 39: 2384, 40: 1397,
    41: 24997, 42: 12059, 43: 147962, 44: 4, 45: 13939, 46: 41, 47: 613, 48: 246984, 49: 2140, 50: 55674,
    51: 1367, 52: 1939, 53: 191, 54: 273, 55: 974, 56: 899, 57: 35, 58: 23, 59: 17, 60: 398,
    61: 4185, 62: 1398, 63: 591, 64: 159, 65: 5739, 66: 2996, 67: 288, 68: 253138, 69: 1291, 70: 38257,
    71: 1433, 72: 1815, 73: 117, 74: 23130, 75: 61061, 76: 3284, 77: 767, 78: 755, 79: 234955, 80: 2751,
    81: 431, 82: 1842, 83: 637, 84: 3, 85: 870, 86: 867, 87: 45167, 88: 25186, 89: 2443, 90: 155188,
    91: 1661, 92: 795, 93: 1556, 94: 304, 95: 1927, 96: 36, 97: 4376, 98: 233, 99: 2, 100: 149826,
    101: 174, 102: 319, 105: 1, 106: 631, 107: 197046, 108: 402, 109: 2, 111: 16, 112: 2571, 113: 139955,
    114: 141046, 115: 16, 116: 8200, 117: 826, 118: 16, 119: 672, 120: 53, 121: 664, 122: 298, 123: 551,
    124: 478, 125: 47110, 126: 451, 127: 938, 128: 81, 129: 3083, 130: 2647, 131: 571, 132: 429746, 133: 515,
    134: 1087, 135: 493, 136: 438, 137: 107172, 138: 284362, 139: 537, 140: 199119, 141: 229081, 142: 316314,
    143: 110033, 144: 93267, 145: 9417, 146: 4802, 147: 374, 148: 105120, 149: 409, 150: 249, 151: 76786,
    152: 6745, 153: 157, 154: 172, 155: 783, 156: 5, 157: 1304, 158: 86725, 159: 1114, 160: 389, 161: 453826,
    162: 336460, 163: 276218, 164: 215859, 165: 886, 166: 46568, 167: 896, 168: 2503, 169: 762, 170: 272536,
    171: 272, 172: 16, 173: 298, 174: 485, 175: 215, 176: 5, 177: 1372, 178: 176, 179: 2035, 180: 326,
    181: 3843, 182: 941, 183: 197, 184: 23, 185: 413, 186: 319706, 187: 10, 188: 2625, 189: 1282, 190: 189,
    191: 946, 192: 213, 193: 6108, 194: 347, 195: 1232, 196: 842, 197: 1639, 198: 784, 199: 5, 200: 331,
    201: 255, 202: 564, 203: 565, 204: 1, 205: 1137, 206: 14, 207: 673, 208: 456, 209: 16760, 210: 736,
    211: 73173, 212: 495, 213: 1153, 214: 16, 215: 1986, 216: 2382, 217: 543, 218: 1156, 219: 1435, 220: 503,
    221: 15, 222: 986, 223: 2221, 224: 14005, 225: 2202, 226: 8219, 227: 341, 228: 926, 229: 175610, 230: 331570,
    231: 126654, 232: 14069, 233: 113910, 234: 257915, 235: 909, 236: 416509, 237: 439139, 238: 193255, 239: 281730,
    240: 59, 241: 601, 242: 682, 243: 2180, 244: 7379, 245: 11, 246: 162059, 247: 1210, 248: 522, 249: 228830,
    250: 452, 251: 10, 252: 252, 253: 40, 254: 823, 255: 4670, 256: 3796, 257: 314, 258: 625, 259: 442,
    260: 2639, 261: 45384, 262: 134051, 263: 188220, 264: 31588, 265: 5172,
}


@dataclass(frozen=True)
class QualityBaseline:
    mode: str
    source: str
    coverage_days: float
    total_rows: int
    daily_avg_rows: float
    zone_counts: dict[int, float]  # 266 buckets: 0 (unknown) + 1..265

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["zone_counts"] = {str(k): v for k, v in self.zone_counts.items()}
        return d

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> QualityBaseline:
        return cls(
            mode=str(data["mode"]),
            source=str(data["source"]),
            coverage_days=float(data["coverage_days"]),
            total_rows=int(data["total_rows"]),
            daily_avg_rows=float(data["daily_avg_rows"]),
            zone_counts={int(k): float(v) for k, v in data["zone_counts"].items()},
        )


def get_frozen_baseline(mode: str) -> QualityBaseline:
    """Return the pre-approved frozen distribution baseline for initial release."""
    coverage_days = 91.0  # 2024 Q1 (Jan 31 + Feb 29 leap year + Mar 31 = 91 days)
    if mode == "full":
        counts: dict[int, float] = {0: 0.0}
        for z in range(ZONE_MIN, ZONE_MAX + 1):
            counts[z] = float(FULL_Q1_2024_ZONE_COUNTS.get(z, 0))
        return QualityBaseline(
            mode="full",
            source="frozen_nyc_tlc_2024_q1_v1",
            coverage_days=coverage_days,
            total_rows=FULL_BASELINE_ROWS,
            daily_avg_rows=FULL_BASELINE_ROWS / coverage_days,
            zone_counts=counts,
        )

    # Demo mode analytical PCG64 distribution baseline (60,000 rows, top10 = 60%, rest = 40%)
    top_set = set(DEMO_TOP10_ZONES)
    per_top = DEMO_TOTAL_ROWS * (DEMO_TOP10_PROB / len(top_set))
    per_rest = DEMO_TOTAL_ROWS * ((1.0 - DEMO_TOP10_PROB) / (ZONE_MAX - len(top_set)))
    counts = {0: 0.0}
    for z in range(ZONE_MIN, ZONE_MAX + 1):
        counts[z] = per_top if z in top_set else per_rest
    return QualityBaseline(
        mode="demo",
        source="frozen_demo_pcg64_seed2026_v1",
        coverage_days=coverage_days,
        total_rows=DEMO_TOTAL_ROWS,
        daily_avg_rows=DEMO_TOTAL_ROWS / coverage_days,
        zone_counts=counts,
    )


def resolve_baseline(
    mode: str,
    previous_snapshot_baseline: dict[str, Any] | None = None,
) -> QualityBaseline:
    """Use previous successful snapshot's baseline when available, else frozen initial baseline."""
    if previous_snapshot_baseline is not None:
        return QualityBaseline.from_dict(previous_snapshot_baseline)
    return get_frozen_baseline(mode)
