import math
import time
from statistics import NormalDist, mean, stdev

HEALTHY, SUSPECTED, UNHEALTHY = "Healthy", "Suspected", "Unhealthy"


class PhiAccrualDetector:
    def __init__(self, expected_interval=1.0, min_std=0.5, suspect_threshold=1.0, unhealthy_threshold=8.0):
        self.expected_interval = expected_interval  # expected interval within heartbeats, 1 when we don't have history

        self.min_std = min_std  # protects against sigma ~ 0
        self.suspect_threshold = suspect_threshold  # Suspected >= 1
        self.unhealthy_threshold = unhealthy_threshold  # Unhealthy >= 8

    def phi(self, heartbeat_arrivals, now=None):
        if not heartbeat_arrivals:
            return None

        now = time.time() if now is None else now
        heartbeat_arrivals = list(heartbeat_arrivals)

        # distribution of interval lengths between consecutive heartbeats
        intervals = [b - a for a, b in zip(heartbeat_arrivals, heartbeat_arrivals[1:])]
        mu = mean(
            intervals) if intervals else self.expected_interval  # expected interval (1 by default) within heartbeats if we don't hae history
        sigma = stdev(intervals) if len(intervals) > 1 else 0.0
        sigma = max(sigma, self.min_std)

        elapsed = now - heartbeat_arrivals[-1]  # time elapsed since last heartbeat
        p_later = 1 - NormalDist(mu, sigma).cdf(elapsed)

        return -math.log10(max(p_later, 1e-12))  # protection from log10(0)

    def status(self, heartbeat_arrivals, now=None):
        phi = self.phi(heartbeat_arrivals, now)
        # Healthy: phi < 1 | Suspected: 1 <= phi < 8 | Unhealthy: phi >= 8 (Cassandra default)
        if phi is None or phi >= self.unhealthy_threshold:
            return UNHEALTHY
        if phi >= self.suspect_threshold:
            return SUSPECTED
        return HEALTHY
