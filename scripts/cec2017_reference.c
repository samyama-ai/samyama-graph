/*
 * Reference values for the CEC2017 port (OPT-01, #1620).
 *
 * Evaluates the competition's own cec17_test_func.cpp at fixed points and
 * prints one line per point:
 *
 *     function <TAB> dimension <TAB> point <TAB> value (%.17g)
 *
 * crates/samyama-optimization/tests/cec2017_matches_reference.rs regenerates
 * the same points and checks the Rust port against these values. The official
 * source is not in this repository (its repository states no licence);
 * scripts/fetch_cec2017_data.py --with-reference-code downloads it, and the
 * file is compiled together with this one:
 *
 *     python3 scripts/fetch_cec2017_data.py --with-reference-code
 *     scripts/cec2017_reference.sh > crates/samyama-optimization/tests/fixtures/cec2017_reference.txt
 *
 * The points, per (function, dimension):
 *   0          the first shift vector, where the function should take 100 * id
 *   1 .. 8     uniform in [-100, 100]^D
 *   9 .. 12    the shift vector plus a uniform offset of +-0.01, +-0.1, +-1, +-10
 * all drawn from one SplitMix64 stream seeded per (function, dimension), so the
 * Rust test can draw the same points without reading them from a file.
 */

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>

void cec17_test_func(double *, double *, int, int, int);

/* The globals cec17_test_func.cpp declares extern. */
double *OShift, *M, *y, *z, *x_bound;
int ini_flag = 0, n_flag, func_flag, *SS;

static uint64_t state;

static uint64_t splitmix64(void) {
    uint64_t r = (state += 0x9E3779B97F4A7C15ULL);
    r = (r ^ (r >> 30)) * 0xBF58476D1CE4E5B9ULL;
    r = (r ^ (r >> 27)) * 0x94D049BB133111EBULL;
    return r ^ (r >> 31);
}

/* A double in [0, 1) from the top 53 bits. */
static double uniform(void) { return (double)(splitmix64() >> 11) * (1.0 / 9007199254740992.0); }

static int read_shift(int id, int nx, double *out) {
    char name[256];
    snprintf(name, sizeof name, "input_data/shift_data_%d.txt", id);
    FILE *f = fopen(name, "r");
    if (!f) return 0;
    for (int i = 0; i < nx; i++)
        if (fscanf(f, "%lf", &out[i]) != 1) { fclose(f); return 0; }
    fclose(f);
    return 1;
}

int main(void) {
    static const int dims[] = {10, 30, 50};
    static const double near[] = {0.01, 0.1, 1.0, 10.0};
    double x[100], o[100], f;

    for (int id = 1; id <= 30; id++) {
        if (id == 2) continue; /* withdrawn by the organisers */
        for (int d = 0; d < 3; d++) {
            int nx = dims[d];
            if (!read_shift(id, nx, o)) {
                fprintf(stderr, "no shift data for F%d D%d; run from the official directory\n", id, nx);
                return 1;
            }
            state = (uint64_t)id * 1000 + (uint64_t)nx;
            for (int k = 0; k <= 12; k++) {
                for (int j = 0; j < nx; j++) {
                    double u = uniform();
                    if (k == 0) x[j] = o[j];
                    else if (k <= 8) x[j] = -100.0 + 200.0 * u;
                    else x[j] = o[j] + near[k - 9] * (2.0 * u - 1.0);
                }
                cec17_test_func(x, &f, nx, 1, id);
                printf("%d\t%d\t%d\t%.17g\n", id, nx, k, f);
            }
        }
    }
    return 0;
}
