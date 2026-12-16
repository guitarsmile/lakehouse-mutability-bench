"""Amostragem determinística sem reposição (Uniforme vs. Lomax truncada de recência),
fórmula hipergeométrica exata de Yao (1977) com covariância não positiva, verificação
determinística por fronteiras reais e simulação Monte Carlo (Contrato Experimental v1.3).
"""

from __future__ import annotations

import math
from typing import Sequence

import numpy as np

from bench.config import ScaleProfile


def _log_comb(n: int, r: int) -> float:
    if r < 0 or r > n:
        return -math.inf
    return math.lgamma(n + 1) - math.lgamma(r + 1) - math.lgamma(n - r + 1)


def _lomax_cdf(age: float, hot_span: int, alpha: float, scale_s: float) -> float:
    """CDF exata da Lomax truncada contínua em [0, hot_span]."""
    if age <= 0.0:
        return 0.0
    if age >= hot_span:
        return 1.0
    max_ratio = 1.0 + (hot_span / scale_s)
    norm = 1.0 - (max_ratio ** (-alpha))
    val = 1.0 - ((1.0 + age / scale_s) ** (-alpha))
    return min(1.0, max(0.0, val / norm))


def expected_files_hit_generalized(
    profile: ScaleProfile, dist: str, n_mutations: int, num_files: int | None = None
) -> dict[str, float | str]:
    """Previsão analítica de ocupação sob partições ideais iguais.

    - `uniform`: esperança exata de Yao (1977) e variância exata por indicadores (covariância <= 0),
      com tratamento analítico nos extremos (m=0, m=1, m > N-k) evitando cancelamento de lgamma.
    - `lomax_recency`: aproximação de Poisson sobre partições iguais (para fronteiras reais e
      variância sob deduplicação, usar `simulate_files_hit_on_bounds`).
    """
    F = num_files or profile.num_base_files
    N = profile.base_rows
    m = n_mutations

    if F < 1 or F > N:
        raise ValueError(f"Número de arquivos F inválido: F={F}, N={N}")
    if m < 0 or m > N:
        raise ValueError(f"Tamanho da amostra m fora do domínio [0, N]: m={m}, N={N}")

    if dist == "uniform":
        if N % F != 0:
            raise ValueError(f"F={F} não divide N={N} em partições iguais")
        k = N // F
        if m == 0:
            return {
                "method": "yao_exact_hypergeometric",
                "expected_files_hit": 0.0,
                "expected_frac": 0.0,
                "std_files": 0.0,
                "pair_covariance": 0.0,
            }
        if m == 1:
            cov_1 = -(1.0 / (F * F)) if F > 1 else 0.0
            return {
                "method": "yao_exact_hypergeometric",
                "expected_files_hit": 1.0,
                "expected_frac": round(1.0 / F, 6),
                "std_files": 0.0,
                "pair_covariance": round(cov_1, 8),
            }
        if m > N - k:
            return {
                "method": "yao_exact_hypergeometric",
                "expected_files_hit": float(F),
                "expected_frac": 1.0,
                "std_files": 0.0,
                "pair_covariance": 0.0,
            }

        log_denom = _log_comb(N, m)
        p0 = math.exp(_log_comb(N - k, m) - log_denom)
        p00 = math.exp(_log_comb(N - 2 * k, m) - log_denom) if (F >= 2 and (N - 2 * k) >= m) else 0.0
        p1 = 1.0 - p0
        exp_files = F * p1
        cov_ij = min(0.0, p00 - (p0 * p0))
        var_files = max(0.0, F * p1 * p0 + F * (F - 1) * cov_ij)
        return {
            "method": "yao_exact_hypergeometric",
            "expected_files_hit": round(exp_files, 4),
            "expected_frac": round(exp_files / F, 6),
            "std_files": round(math.sqrt(var_files), 4),
            "pair_covariance": round(cov_ij, 8),
        }

    if dist == "lomax_recency":
        rows_per_file = N / F
        hot_span = max(m * 4, int(N * profile.lomax_hot_fraction))
        hot_span = min(hot_span, N)
        alpha = profile.lomax_alpha
        scale_s = max(1000.0, hot_span * 0.08)

        exp_files = 0.0
        var_indep_upper = 0.0
        for f in range(F):
            age_lo = (F - 1 - f) * rows_per_file
            age_hi = (F - f) * rows_per_file
            q_f = _lomax_cdf(age_hi, hot_span, alpha, scale_s) - _lomax_cdf(age_lo, hot_span, alpha, scale_s)
            prob_hit = 1.0 - math.exp(-m * max(0.0, q_f))
            exp_files += prob_hit
            var_indep_upper += prob_hit * (1.0 - prob_hit)
        return {
            "method": "poisson_approx_equal_partitions",
            "expected_files_hit": round(exp_files, 4),
            "expected_frac": round(exp_files / F, 6),
            "std_files_indep_upper": round(math.sqrt(var_indep_upper), 4),
        }

    raise ValueError(f"Distribuição inválida: {dist}")


def sample_positions_without_replacement(
    rng: np.random.Generator, total_live: int, pick_n: int, dist: str, profile: ScaleProfile
) -> np.ndarray:
    """Retorna índices únicos em [0, total_live) preservando exatamente a densidade sorteada."""
    if pick_n < 0 or pick_n > total_live:
        raise ValueError(f"pick_n={pick_n} fora de [0, {total_live}]")
    if pick_n == 0:
        return np.empty(0, dtype=np.int64)

    if dist == "uniform":
        return rng.choice(total_live, size=pick_n, replace=False)

    if dist == "lomax_recency":
        hot_span = max(pick_n * 4, int(total_live * profile.lomax_hot_fraction))
        hot_span = min(hot_span, total_live)
        start_pos = total_live - hot_span
        alpha = profile.lomax_alpha
        scale_s = max(1000.0, hot_span * 0.08)

        chosen: set[int] = set()
        max_ratio = 1.0 + (hot_span / scale_s)
        norm = 1.0 - (max_ratio ** (-alpha))
        while len(chosen) < pick_n:
            need = pick_n - len(chosen)
            draw = max(int(need * 1.6), 4096)
            u = rng.random(draw)
            ages = np.floor(scale_s * ((1.0 - u * norm) ** (-1.0 / alpha) - 1.0)).astype(np.int64)
            ages = np.clip(ages, 0, hot_span - 1)
            positions = (total_live - 1) - ages
            _, first_idx = np.unique(positions, return_index=True)
            ordered_unique = positions[np.sort(first_idx)]
            for pos in ordered_unique.tolist():
                if pos >= start_pos and pos not in chosen:
                    chosen.add(pos)
                    if len(chosen) == pick_n:
                        break
        return np.fromiter(chosen, dtype=np.int64, count=pick_n)

    raise ValueError(f"Distribuição inválida: {dist}")


def validate_file_bounds(file_bounds: Sequence[tuple[int, int]], expected_n: int) -> tuple[np.ndarray, np.ndarray]:
    """Valida que as fronteiras (lo, hi) formam partição estritamente disjunta e contígua de 1..expected_n."""
    if not file_bounds:
        raise ValueError("file_bounds vazio")
    ordered = sorted((int(lo), int(hi)) for lo, hi in file_bounds)
    if ordered[0][0] != 1:
        raise ValueError(f"Fronteiras não começam em 1: lo[0]={ordered[0][0]}")
    if ordered[-1][1] != expected_n:
        raise ValueError(f"Fronteiras não terminam em {expected_n}: hi[-1]={ordered[-1][1]}")
    for i, (lo, hi) in enumerate(ordered):
        if lo > hi:
            raise ValueError(f"Intervalo invertido no arquivo {i}: ({lo}, {hi})")
        if i > 0 and lo != ordered[i - 1][1] + 1:
            raise ValueError(
                f"Lacuna ou sobreposição entre arquivo {i-1} ({ordered[i-1]}) e {i} ({(lo, hi)})"
            )
    lo_arr = np.array([lo for lo, _ in ordered], dtype=np.int64)
    hi_arr = np.array([hi for _, hi in ordered], dtype=np.int64)
    return lo_arr, hi_arr


def count_deterministic_files_hit(
    order_ids: np.ndarray, file_bounds: Sequence[tuple[int, int]], expected_n: int
) -> int:
    """Conta exatamente quantos arquivos reais recebem >= 1 chave de `order_ids` (sem clip silencioso)."""
    lo_arr, hi_arr = validate_file_bounds(file_bounds, expected_n)
    if order_ids.size == 0:
        return 0
    ids = np.asarray(order_ids, dtype=np.int64)
    if int(ids.min()) < 1 or int(ids.max()) > expected_n:
        raise ValueError(f"order_ids fora de [1, {expected_n}]: min={ids.min()} max={ids.max()}")
    idx = np.searchsorted(hi_arr, ids, side="left")
    if np.any(idx >= len(hi_arr)) or np.any(ids < lo_arr[idx]) or np.any(ids > hi_arr[idx]):
        raise ValueError("Falha de mapeamento de chave para fronteira real")
    return int(np.unique(idx).size)


def simulate_files_hit_on_bounds(
    profile: ScaleProfile,
    dist: str,
    n_mutations: int,
    file_bounds: Sequence[tuple[int, int]],
    n_trials: int = 1000,
    seed: int = 99991,
) -> dict[str, float | int | str]:
    """Simulação Monte Carlo sobre as fronteiras reais (min_order_id, max_order_id) dos arquivos no snapshot."""
    lo_arr, hi_arr = validate_file_bounds(file_bounds, profile.base_rows)
    F = len(hi_arr)
    N = profile.base_rows
    rng = np.random.default_rng(seed)

    eff_trials = n_trials if n_mutations <= 2_000 else min(n_trials, 200)
    hits = np.empty(eff_trials, dtype=np.int32)

    for i in range(eff_trials):
        pos = sample_positions_without_replacement(rng, N, n_mutations, dist, profile)
        order_ids = pos + 1
        idx = np.searchsorted(hi_arr, order_ids, side="left")
        if np.any(ids_bad := (idx >= F) | (order_ids < lo_arr[np.minimum(idx, F - 1)])):
            raise ValueError(f"Chave fora de fronteira na simulação Monte Carlo: {order_ids[ids_bad][:5]}")
        hits[i] = int(np.unique(idx).size)

    return {
        "method": "monte_carlo_real_bounds",
        "trials": eff_trials,
        "expected_files_hit": round(float(np.mean(hits)), 4),
        "expected_frac": round(float(np.mean(hits)) / F, 6),
        "std_files": round(float(np.std(hits, ddof=1)), 4) if eff_trials > 1 else 0.0,
        "p05_files": round(float(np.percentile(hits, 5)), 2),
        "p95_files": round(float(np.percentile(hits, 95)), 2),
    }
