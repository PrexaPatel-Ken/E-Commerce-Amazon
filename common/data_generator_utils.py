"""Realistic value pools and the generic dataset generation engine.

Contains embedded word pools (names, cities, categories, brands) so no
external package (e.g. Faker) is required - Databricks Free Edition safe.
Provides:
- realistic domain value pools and constants
- ``TimestampSampler`` - 12-month historical timestamps with seasonality,
  weekend and festive-demand patterns (all controlled by config.yaml)
- ``GenerationContext`` - deterministic per-batch RNG + discrepancy tooling
- master row builders (customers, products) with configurable corruption
- ``DatasetGenerator`` - the generic checkpointed, audited, retrying batch
  generation engine used by every notebook
"""
from __future__ import annotations

import bisect
import logging
import random
import re
import time
from datetime import date, datetime, timedelta
from typing import Any, Callable, Dict, List, Optional

from common.audit_logger import utcnow
from common.discrepancy_generator import (
    DiscrepancyBuffer,
    DiscrepancyGenerator,
    bad_email,
    bad_phone,
)
from common.id_generator import dataset_seed

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Realistic value pools (no Faker dependency)
# ---------------------------------------------------------------------------
FIRST_NAMES = [
    "Aarav", "Aditi", "Akash", "Amit", "Ananya", "Anika", "Arjun", "Asha",
    "Bhavna", "Carlos", "Chen", "Deepak", "Diya", "Elena", "Farhan", "Fatima",
    "Gaurav", "Geeta", "Hannah", "Harsh", "Ishaan", "Ivy", "Jasmin", "Kabir",
    "Kavya", "Lakshmi", "Meera", "Mohit", "Nadia", "Nikhil", "Olivia", "Omkar",
    "Priya", "Rahul", "Riya", "Rohan", "Sana", "Sneha", "Tara", "Vikram",
    "Wei", "Yash", "Zara",
]
LAST_NAMES = [
    "Agarwal", "Bhatt", "Chauhan", "Desai", "Dutta", "Fernandez", "Garcia",
    "Gupta", "Iyer", "Joshi", "Kapoor", "Khan", "Kulkarni", "Lopez", "Mehta",
    "Mishra", "Nair", "Nguyen", "Patel", "Patil", "Rao", "Reddy", "Sarma",
    "Shah", "Sharma", "Silva", "Singh", "Smith", "Tanaka", "Verma", "Wang", "Yadav",
]
CITIES = [  # (city, state, country)
    ("Mumbai", "Maharashtra", "India"), ("Delhi", "Delhi", "India"),
    ("Bengaluru", "Karnataka", "India"), ("Hyderabad", "Telangana", "India"),
    ("Chennai", "Tamil Nadu", "India"), ("Kolkata", "West Bengal", "India"),
    ("Pune", "Maharashtra", "India"), ("Ahmedabad", "Gujarat", "India"),
    ("Jaipur", "Rajasthan", "India"), ("Lucknow", "Uttar Pradesh", "India"),
    ("Indore", "Madhya Pradesh", "India"), ("Kochi", "Kerala", "India"),
    ("Nagpur", "Maharashtra", "India"), ("Chandigarh", "Punjab", "India"),
    ("New York", "New York", "USA"), ("San Francisco", "California", "USA"),
    ("Chicago", "Illinois", "USA"), ("Austin", "Texas", "USA"),
    ("Seattle", "Washington", "USA"), ("London", "England", "UK"),
    ("Manchester", "England", "UK"), ("Toronto", "Ontario", "Canada"),
    ("Sydney", "New South Wales", "Australia"), ("Singapore", "Singapore", "Singapore"),
    ("Dubai", "Dubai", "UAE"), ("Berlin", "Berlin", "Germany"),
    ("Paris", "Ile-de-France", "France"), ("Tokyo", "Tokyo", "Japan"),
]
EMAIL_DOMAINS = [
    "gmail.com", "yahoo.com", "outlook.com", "hotmail.com",
    "protonmail.com", "icloud.com", "rediffmail.com", "aol.com",
]
CATEGORIES = {
    "Electronics": ["Smartphones", "Laptops", "Audio", "Wearables", "Cameras"],
    "Home & Kitchen": ["Cookware", "Furniture", "Decor", "Appliances"],
    "Fashion": ["Men's Clothing", "Women's Clothing", "Footwear", "Accessories"],
    "Books": ["Fiction", "Non-Fiction", "Academic", "Comics"],
    "Beauty & Health": ["Skincare", "Haircare", "Wellness", "Fragrance"],
    "Sports & Outdoors": ["Fitness Gear", "Cycling", "Team Sports", "Camping"],
    "Toys & Games": ["Board Games", "Action Figures", "Puzzles", "Educational"],
    "Grocery": ["Snacks", "Beverages", "Staples", "Organic"],
    "Automotive": ["Car Care", "Accessories", "Tools", "Tyres"],
    "Office & Stationery": ["Writing", "Desk Organizers", "Paper", "Printers"],
}
BRANDS = {
    "Electronics": ["TechOne", "VoltEdge", "NexaCore", "Pixelio", "Zenwave"],
    "Home & Kitchen": ["HomeCraft", "KitchenPro", "NestFine", "UrbanLiving"],
    "Fashion": ["UrbanThread", "StyleFox", "ClassicCo", "Vogueline"],
    "Books": ["PagePress", "Inkwell", "LoreBooks", "ReadMore"],
    "Beauty & Health": ["GlowLab", "PureCare", "VitaBloom", "HerbalNest"],
    "Sports & Outdoors": ["FitForge", "TrailPeak", "SportAxis", "ActiveEdge"],
    "Toys & Games": ["PlayBright", "FunWorks", "ToyVerse", "KidCraft"],
    "Grocery": ["FreshField", "SnackLane", "OrganicRoots", "DailyHarvest"],
    "Automotive": ["AutoPrime", "RoadMate", "CarCraft", "MotoPro"],
    "Office & Stationery": ["PaperTrail", "DeskMate", "InkFlow", "OfficePro"],
}
PRODUCT_ADJECTIVES = [
    "Premium", "Classic", "Deluxe", "Ultra", "Compact", "Pro", "Max",
    "Lite", "Essential", "Signature", "Plus", "Elite",
]
PRICE_RANGES = {  # (low, high) per category
    "Electronics": (19, 2500), "Home & Kitchen": (9, 900), "Fashion": (5, 400),
    "Books": (3, 60), "Beauty & Health": (4, 120), "Sports & Outdoors": (7, 350),
    "Toys & Games": (5, 150), "Grocery": (1, 40), "Automotive": (6, 500),
    "Office & Stationery": (2, 80),
}

# ---------------------------------------------------------------------------
# Domain value sets
# ---------------------------------------------------------------------------
CUSTOMER_TYPES = ["Premium", "Regular", "New"]
STOCK_STATUSES = ["IN_STOCK", "OUT_OF_STOCK", "PREORDER", "DISCONTINUED"]
STOCK_STATUS_TYPOS = ["AVAILBLE", "IN STOCK", "instock", "OUTSTOCK"]
VENDOR_STATUSES = ["ACTIVE", "SUSPENDED", "INACTIVE"]
ORDER_STATUSES = ["PLACED", "CONFIRMED", "SHIPPED", "DELIVERED", "CANCELLED", "RETURNED"]
PAYMENT_METHODS = ["UPI", "Credit Card", "Debit Card", "Cash on Delivery"]
PAYMENT_METHODS_INVALID = ["Bitcoin", "Crypto", "Net Banking", "Store Credit"]
PAYMENT_STATUSES = ["SUCCESS", "PENDING", "FAILED", "REFUNDED"]
SHIPMENT_STATUSES = ["ORDER_PLACED", "PICKED_UP", "IN_TRANSIT", "OUT_FOR_DELIVERY", "DELIVERED"]
SHIPMENT_STATUS_TYPOS = ["INTRANSIT", "OUT FOR DELIVRY", "DELEVERED", "PICKED UP"]
ACTIVITY_TYPES = ["ADD", "REMOVE"]
OFFER_STATUSES = ["ACTIVE", "EXPIRED", "SCHEDULED", "CANCELLED"]
COUPON_STATUSES = ["ACTIVE", "EXPIRED", "DISABLED"]

# Seasonal demand multipliers per month (Jan..Dec) - shopping-season shaped
MONTH_WEIGHTS = {
    1: 0.90, 2: 0.80, 3: 0.90, 4: 0.85, 5: 0.90, 6: 0.85,
    7: 0.90, 8: 0.90, 9: 0.95, 10: 1.10, 11: 1.35, 12: 1.50,
}
# (month, day, boost) festive/f sale events; boost applies to the day and 2 prior
FESTIVE_DAYS = [
    (1, 26, 1.8),   # Republic Day sale
    (8, 15, 1.5),   # Independence Day sale
    (10, 20, 1.7),  # Festive-season peak (Diwali window)
    (11, 27, 2.0),  # Black Friday
    (12, 25, 2.0),  # Christmas
    (12, 31, 1.8),  # New Year's Eve
]
WEEKEND_FACTOR = 1.25
WEEKDAY_FACTOR = 0.90
HOUR_WEIGHTS = [  # 24 hourly activity weights (low night, evening peak)
    0.2, 0.1, 0.1, 0.1, 0.1, 0.2, 0.4, 0.8, 1.5, 2.0, 2.2, 2.0,
    1.6, 1.4, 1.5, 1.6, 1.8, 2.0, 2.2, 2.5, 2.8, 2.6, 2.0, 0.8,
]


def _festive_boost(day: date) -> float:
    for month, dom, boost in FESTIVE_DAYS:
        try:
            fest = date(day.year, month, dom)
        except ValueError:
            continue
        if fest - timedelta(days=2) <= day <= fest:
            return boost
    return 1.0


class TimestampSampler:
    """Samples realistic historical timestamps inside the configured window.

    Day weights combine monthly seasonality, weekend patterns, and festive
    spikes - each independently switchable from config.yaml.
    """

    def __init__(self, hist_cfg: Dict[str, Any]):
        start = date.fromisoformat(str(hist_cfg["historical_start_date"]))
        end = date.fromisoformat(str(hist_cfg["historical_end_date"]))
        seasonality = bool(hist_cfg.get("enable_seasonality", True))
        weekend = bool(hist_cfg.get("enable_weekend_patterns", True))
        festive = bool(hist_cfg.get("enable_festive_patterns", True))
        days: List[date] = []
        weights: List[float] = []
        current = start
        while current <= end:
            weight = MONTH_WEIGHTS.get(current.month, 1.0) if seasonality else 1.0
            if weekend:
                weight *= WEEKEND_FACTOR if current.weekday() >= 5 else WEEKDAY_FACTOR
            if festive:
                weight *= _festive_boost(current)
            days.append(current)
            weights.append(max(weight, 0.05))
            current += timedelta(days=1)
        self._days = days
        self._cum: List[float] = []
        accumulator = 0.0
        for weight in weights:
            accumulator += weight
            self._cum.append(accumulator)
        self._total = accumulator
        self._hour_cum: List[float] = []
        hour_acc = 0.0
        for hour_weight in HOUR_WEIGHTS:
            hour_acc += hour_weight
            self._hour_cum.append(hour_acc)

    def sample(self, rng: random.Random) -> datetime:
        """Return a realistic timestamp (weighted day + weighted hour)."""
        day = self._days[-1]
        if self._days:
            target = rng.random() * self._total
            index = bisect.bisect_right(self._cum, target)
            day = self._days[min(index, len(self._days) - 1)]
        target_hour = rng.random() * self._hour_cum[-1]
        hour = bisect.bisect_right(self._hour_cum, target_hour)
        hour = min(hour, 23)
        return datetime(day.year, day.month, day.day, hour, rng.randint(0, 59), rng.randint(0, 59))


class GenerationContext:
    """Per-batch context: deterministic RNG, discrepancy tooling, FK pools."""

    def __init__(self, config: Dict[str, Any], seed_key: str, batch_seq: int, dirty: bool = True):
        self.config = config
        self.dataset = seed_key
        self.batch_seq = batch_seq
        self.rng = random.Random(dataset_seed(config["project"]["random_seed"], seed_key, batch_seq))
        self.dirty = dirty and bool(config["project"].get("enable_data_discrepancies", False))
        self.discrep = DiscrepancyGenerator(config)
        self.sampler = TimestampSampler(config["historical"])
        self.hist = config["historical"]
        self.batch_id: Optional[str] = None
        self.log_buffer: Optional[DiscrepancyBuffer] = None
        self.pools: Dict[str, List[str]] = {}  # valid FK id pools, attached by caller

    def hit(self, dtype: str) -> bool:
        return self.dirty and self.discrep.hit(dtype, self.rng)

    def log(self, record_id: Any, dtype: str, description: str, severity: Optional[str] = None) -> None:
        if self.log_buffer is not None:
            self.log_buffer.add(
                source_dataset=self.dataset,
                record_id=str(record_id),
                dtype=dtype,
                description=description,
                batch_id=self.batch_id,
                severity=severity,
            )

    def pick(self, pool_name: str) -> Any:
        """Draw a valid FK value from an attached pool."""
        pool = self.pools.get(pool_name)
        if not pool:
            raise ValueError(f"FK pool '{pool_name}' not attached to context")
        return self.rng.choice(pool)


# ---------------------------------------------------------------------------
# Shared realistic-value helpers
# ---------------------------------------------------------------------------
def random_email(rng: random.Random, first: str, last: str) -> str:
    return f"{first.lower()}.{last.lower()}{rng.randint(1, 9999)}@{rng.choice(EMAIL_DOMAINS)}"


def random_phone(rng: random.Random) -> str:
    digits = "".join(rng.choices("0123456789", k=10))
    return f"{rng.choice(['+91', '+1'])} {digits[:5]} {digits[5:]}"


def random_category(rng: random.Random) -> str:
    return rng.choice(list(CATEGORIES))


# ---------------------------------------------------------------------------
# Master row builders: clean base first (deterministic), then corruption.
# Clean reference tables and dirty source tables therefore share base rows.
# ---------------------------------------------------------------------------
def build_customer_base(ctx: GenerationContext, i: int) -> Dict[str, Any]:
    rng = ctx.rng
    first, last = rng.choice(FIRST_NAMES), rng.choice(LAST_NAMES)
    city, state, country = rng.choice(CITIES)
    registered = ctx.sampler.sample(rng)
    customer_type = rng.choices(CUSTOMER_TYPES, weights=[20, 60, 20])[0]
    return {
        "customer_id": f"CUST{i:07d}",
        "customer_name": f"{first} {last}",
        "email": random_email(rng, first, last),
        "phone_number": random_phone(rng),
        "city": city,
        "state": state,
        "country": country,
        "customer_type": customer_type,
        "registration_date": registered.date(),
        "updated_at": registered + timedelta(days=rng.randint(1, 300)),
    }


def corrupt_customer(ctx: GenerationContext, row: Dict[str, Any]) -> None:
    rng = ctx.rng
    cid = row["customer_id"]
    if ctx.hit("null_values"):
        row["email"] = None
        ctx.log(cid, "null_values", "customer email is missing (null)")
    if ctx.hit("null_values"):
        row["city"] = None
        row["state"] = None
        ctx.log(cid, "null_values", "city and state are missing (null)")
    if ctx.hit("incorrect_formats"):
        row["email"] = bad_email(rng)
        ctx.log(cid, "incorrect_formats", "email has an invalid format")
    if ctx.hit("duplicate_records") and row.get("email") and str(row["email"]).count("@") == 1:
        # strip the unique numeric suffix so multiple customers share one address
        local, domain = str(row["email"]).split("@", 1)
        row["email"] = f"{re.sub(r'[0-9]+$', '', local)}@{domain}"
        ctx.log(cid, "duplicate_records", "duplicate email shared across customer records")
    if ctx.hit("invalid_business_values"):
        row["registration_date"] = (utcnow() + timedelta(days=rng.randint(30, 720))).date()
        ctx.log(cid, "invalid_business_values", "registration_date is in the future")
    if ctx.hit("conflicting_updates"):
        shifted = row["registration_date"] - timedelta(days=rng.randint(1, 90))
        # date - timedelta yields a date; coerce to datetime for the TIMESTAMP column
        row["updated_at"] = datetime(shifted.year, shifted.month, shifted.day)
        ctx.log(cid, "conflicting_updates", "updated_at earlier than registration_date")


def build_customer_rows(ctx: GenerationContext, start: int, count: int) -> List[Dict[str, Any]]:
    rows = []
    for i in range(start, start + count):
        row = build_customer_base(ctx, i)
        if ctx.dirty:
            corrupt_customer(ctx, row)
        rows.append(row)
    return rows


def build_product_base(ctx: GenerationContext, i: int) -> Dict[str, Any]:
    rng = ctx.rng
    category = random_category(rng)
    subcategory = rng.choice(CATEGORIES[category])
    brand = rng.choice(BRANDS[category])
    low, high = PRICE_RANGES[category]
    created = ctx.sampler.sample(rng)
    stock = rng.choices(STOCK_STATUSES, weights=[70, 15, 10, 5])[0]
    return {
        "product_id": f"PROD{i:07d}",
        "product_name": f"{rng.choice(PRODUCT_ADJECTIVES)} {brand} {subcategory.rstrip('s')} {rng.randint(100, 9999)}",
        "category": category,
        "subcategory": subcategory,
        "brand": brand,
        "price": round(rng.uniform(low, high), 2),
        "rating": round(rng.uniform(1.0, 5.0), 1),
        "stock_status": stock,
        "created_at": created,
        "updated_at": created + timedelta(days=rng.randint(1, 180)),
    }


def corrupt_product(ctx: GenerationContext, row: Dict[str, Any]) -> None:
    rng = ctx.rng
    pid = row["product_id"]
    if ctx.hit("null_values"):
        row["product_name"] = None
        ctx.log(pid, "null_values", "product name is missing (null)")
    if ctx.hit("null_values"):
        row["category"] = None
        row["subcategory"] = None
        ctx.log(pid, "null_values", "category and subcategory are missing (null)")
    if ctx.hit("invalid_business_values"):
        choice = rng.random()
        if choice < 0.5:
            row["price"] = -round(abs(rng.uniform(5, 500)), 2)
            ctx.log(pid, "invalid_business_values", "negative price")
        else:
            row["price"] = 0.0
            ctx.log(pid, "invalid_business_values", "zero price")
    if ctx.hit("invalid_business_values"):
        row["rating"] = round(rng.uniform(5.5, 9.5), 1)
        ctx.log(pid, "invalid_business_values", "rating outside valid 1-5 range")
    if ctx.hit("incorrect_formats"):
        row["stock_status"] = rng.choice(STOCK_STATUS_TYPOS)
        ctx.log(pid, "incorrect_formats", "stock status uses an incorrect format/typo")


def build_product_rows(ctx: GenerationContext, start: int, count: int) -> List[Dict[str, Any]]:
    rows = []
    for i in range(start, start + count):
        row = build_product_base(ctx, i)
        if ctx.dirty:
            corrupt_product(ctx, row)
        rows.append(row)
    return rows


# ---------------------------------------------------------------------------
# Generic checkpointed, audited generation engine
# ---------------------------------------------------------------------------
class DatasetGenerator:
    """Bounded-memory batch generation with resume, retries, audit, and
    discrepancy logging. Every finite dataset in the platform flows through it.
    """

    def __init__(self, spark, config: Dict[str, Any], storage, audit):
        self.spark = spark
        self.config = config
        self.storage = storage
        self.audit = audit
        gen_cfg = config["generation"]
        self.batch_size = int(gen_cfg["generation_batch_size"])
        self.partitions = int(gen_cfg["spark_partition_count"])
        self.write_mode = gen_cfg["write_mode"]
        self.retry_count = int(gen_cfg["retry_count"])
        self.retry_delay = int(gen_cfg["retry_delay_seconds"])
        self.checkpoints_enabled = bool(gen_cfg.get("generation_checkpoint_enabled", True))
        self.resume_enabled = (
            bool(config["project"].get("enable_resume_generation", True))
            and self.checkpoints_enabled
        )
        self.buffer = DiscrepancyBuffer()
        self.buffer.attach(spark, storage)

    def _write_with_retry(self, df, table: str) -> None:
        last_error: Optional[Exception] = None
        for attempt in range(self.retry_count + 1):
            try:
                df.write.mode(self.write_mode).saveAsTable(table)
                return
            except Exception as exc:  # noqa: BLE001
                last_error = exc
                logger.warning(
                    "Write to %s failed (attempt %d/%d): %s",
                    table, attempt + 1, self.retry_count + 1, exc,
                )
                if attempt < self.retry_count:
                    time.sleep(self.retry_delay)
        raise RuntimeError(f"Write to {table} failed after {self.retry_count + 1} attempts") from last_error

    def generate(
        self,
        *,
        dataset_name: str,
        table_kind: str,  # "source" | "ref"
        table_key: str,
        total: int,
        row_builder: Callable[[GenerationContext, int, int], List[Dict[str, Any]]],
        source_type: str = "batch",
        dirty: bool = True,
        seed_key: Optional[str] = None,
        checkpoint_key: Optional[str] = None,
        pools: Optional[Dict[str, List[str]]] = None,
        batch_size: Optional[int] = None,
        batch_callback: Optional[Callable[[int, int, int], None]] = None,
    ) -> Dict[str, Any]:
        """Generate ``total`` rows into the target table with full audit trail.

        Row builders receive a GenerationContext and return dirty or clean rows;
        ingestion metadata (ingestion/processing timestamps, batch id) is added
        centrally here. Duplicates are injected at batch level for dirty tables.
        """
        seed_key = seed_key or dataset_name
        checkpoint_key = checkpoint_key or dataset_name
        effective_batch = int(batch_size or self.batch_size)
        if table_kind == "source":
            physical = self.storage.source_base(table_key)
            full_table = self.storage.source_table(table_key)
        elif table_kind == "ref":
            physical = f"ref_{table_key}"
            full_table = self.storage.ref_table(table_key)
        else:
            raise ValueError(f"table_kind must be 'source' or 'ref', got '{table_kind}'")
        schema = self.storage.schema_for(physical)
        self.storage.ensure_table(physical, full_table)

        start = 0
        if self.resume_enabled:
            checkpoint = self.storage.load_checkpoint(checkpoint_key)
            start = int(checkpoint.get("generated", 0))
            if start:
                logger.info("Resuming '%s' from %d/%d records (checkpoint)", dataset_name, start, total)
        if start >= total:
            logger.info("'%s' already complete (%d records); skipping", dataset_name, start)
            batch_id = self.audit.start_generation(dataset_name, source_type, total)
            self.audit.complete_generation(
                batch_id, dataset_name, source_type, total,
                generated_record_count=start, ingested_record_count=start,
                discrepancy_record_count=0,
                generation_start_timestamp=utcnow(),
                generation_status="SKIPPED_ALREADY_COMPLETE",
            )
            return {
                "dataset": dataset_name, "table": full_table, "requested": total,
                "generated": start, "discrepancies": 0, "status": "SKIPPED_ALREADY_COMPLETE",
            }

        batch_id = self.audit.start_generation(dataset_name, source_type, total)
        start_ts = utcnow()
        generated = start
        discrepancy_rows = 0
        dup_rate = 0.0
        if dirty:
            spec = self.config["discrepancies"]["duplicate_records"]
            globally_enabled = bool(
                self.config["project"].get("enable_data_discrepancies", False)
            )
            dup_rate = float(spec["rate"]) if globally_enabled and spec.get("enabled") else 0.0
        try:
            for offset in range(start, total, effective_batch):
                count = min(effective_batch, total - offset)
                batch_seq = offset // effective_batch
                ctx = GenerationContext(self.config, seed_key, batch_seq, dirty=dirty)
                ctx.batch_id = batch_id
                ctx.log_buffer = self.buffer
                ctx.pools = pools or {}

                before = self.buffer.total_logged + len(self.buffer)
                rows = row_builder(ctx, offset, count)

                # Batch-level duplicate records (exact copies of sampled rows)
                if dirty and dup_rate > 0:
                    duplicate_count = round(count * dup_rate)
                    for _ in range(duplicate_count):
                        victim = rows[ctx.rng.randrange(len(rows))]
                        rows.append(dict(victim))
                        record_key = victim.get("customer_id") or victim.get("product_id") \
                            or victim.get("vendor_id") or victim.get("event_id") \
                            or victim.get("shipment_id") or victim.get("change_id") \
                            or victim.get("transaction_id") or victim.get("wishlist_event_id") \
                            or victim.get("catalog_id") or victim.get("inventory_id") \
                            or victim.get("offer_id") or victim.get("coupon_id") or "unknown"
                        ctx.log(record_key, "duplicate_records", "exact duplicate record injected")

                # Central ingestion metadata
                ingested_at = utcnow()
                for row in rows:
                    row["ingestion_timestamp"] = ingested_at
                    row["processing_timestamp"] = ingested_at
                    row["generation_batch_id"] = batch_id

                df = self.spark.createDataFrame(rows, schema=schema)
                if self.partitions > 0:
                    df = df.repartition(self.partitions)
                self._write_with_retry(df, full_table)

                generated += len(rows)
                discrepancy_rows += (self.buffer.total_logged + len(self.buffer)) - before
                if self.checkpoints_enabled:
                    self.storage.save_checkpoint(
                        checkpoint_key,
                        {
                            "dataset": dataset_name,
                            "generated": generated,
                            "last_offset": offset,
                            "batch_id": batch_id,
                            "table": full_table,
                            "updated_at": utcnow().isoformat(),
                        },
                    )
                logger.info(
                    "%s: batch %d done (%d rows) - %d/%d total",
                    dataset_name, batch_seq, len(rows), generated, total,
                )
                if batch_callback is not None:
                    batch_callback(batch_seq, len(rows), generated)

            self.buffer.flush()
            self.audit.complete_generation(
                batch_id, dataset_name, source_type, total,
                generated_record_count=generated, ingested_record_count=generated,
                discrepancy_record_count=discrepancy_rows,
                generation_start_timestamp=start_ts, generation_status="COMPLETED",
            )
            return {
                "dataset": dataset_name, "table": full_table, "requested": total,
                "generated": generated, "discrepancies": discrepancy_rows,
                "status": "COMPLETED",
            }
        except Exception as exc:  # noqa: BLE001
            self.buffer.flush()
            self.audit.complete_generation(
                batch_id, dataset_name, source_type, total,
                generated_record_count=generated, ingested_record_count=generated,
                discrepancy_record_count=discrepancy_rows,
                generation_start_timestamp=start_ts,
                generation_status="FAILED", error_message=str(exc),
            )
            raise


def load_id_pool(spark, table: str, column: str, limit: Optional[int] = None) -> List[str]:
    """Load valid FK id values from a table column into a driver-side list.

    Used to attach realistic foreign-key pools (customer ids, product ids,
    order ids, shipment ids) to GenerationContexts.
    """
    frame = spark.table(table).select(column).na.drop()
    if limit:
        frame = frame.limit(limit)
    return [row[column] for row in frame.collect()]
