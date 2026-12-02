"""Pure cost functions. All money is in USD.

Formulas
--------
GPU-time pricing (dedicated hardware billed per hour):

    cost_per_million_tokens = gpu_price_per_hour / (3600 * tokens_per_second) * 1_000_000

``tokens_per_second`` is the *aggregate* rate across all concurrent requests
the hardware was serving, so the figure falls as utilisation rises.

Token pricing (shared endpoints billed per token):

    request_cost = input_tokens / 1e6 * price_in_per_m + output_tokens / 1e6 * price_out_per_m

Aggregates:

    cost_per_1k_requests = total_cost / n_requests * 1000
    cost_per_generation  = total_cost / n_generations
    gpu_time_cost        = gpu_price_per_hour * seconds / 3600
"""
from __future__ import annotations


def cost_per_million_tokens(gpu_price_per_hour: float, tokens_per_second: float) -> float:
    if gpu_price_per_hour < 0:
        raise ValueError("price must be non-negative")
    if tokens_per_second <= 0:
        return float("inf")
    return gpu_price_per_hour / (3600.0 * tokens_per_second) * 1_000_000


def token_cost(input_tokens: int, output_tokens: int,
               price_in_per_m: float, price_out_per_m: float) -> float:
    if min(input_tokens, output_tokens) < 0 or min(price_in_per_m, price_out_per_m) < 0:
        raise ValueError("tokens and prices must be non-negative")
    return input_tokens / 1e6 * price_in_per_m + output_tokens / 1e6 * price_out_per_m


def cost_per_1k_requests(total_cost: float, n_requests: int) -> float | None:
    if n_requests <= 0:
        return None
    return total_cost / n_requests * 1000.0


def cost_per_generation(total_cost: float, n_generations: int) -> float | None:
    if n_generations <= 0:
        return None
    return total_cost / n_generations


def gpu_time_cost(gpu_price_per_hour: float, seconds: float) -> float:
    if gpu_price_per_hour < 0 or seconds < 0:
        raise ValueError("price and seconds must be non-negative")
    return gpu_price_per_hour * seconds / 3600.0
