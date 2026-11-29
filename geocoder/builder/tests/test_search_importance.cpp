#include "search_importance.h"
#include "test_framework.h"
#include "types.h"

TEST(linked_importance_keeps_the_wiki_and_raster_candidates_that_can_win) {
    constexpr unsigned rank = 16, later_rank = 17;
    constexpr uint32_t fallback = DEFAULT_SEARCH_IMPORTANCE_UNITS - rank * SEARCH_IMPORTANCE_RANK_STEP;
    constexpr uint32_t wiki = fallback + 10, higher_wiki = fallback + 30;
    constexpr uint16_t own_sample = 20, linked_sample = 50;
    constexpr uint32_t rank_flag = IMPORTANCE_RANK_FLAG | rank;
    const auto packed = [](unsigned r, uint16_t sample) {
        return ((r + 1) << IMPORTANCE_RASTER_BITS) | sample;
    };
    const struct {
        uint32_t own_wiki, linked_wiki;
        unsigned own_rank, linked_rank;
        uint16_t own_pixel, linked_pixel;
        uint32_t shipped, raster;
    } cases[] = {
        {wiki, higher_wiki, rank, rank, own_sample, linked_sample, higher_wiki, 0},
        {wiki, 0, rank, rank, own_sample, linked_sample, wiki, packed(rank, linked_sample)},
        {0, wiki, rank, rank, own_sample, linked_sample, wiki, packed(rank, own_sample)},
        {0, 0, rank, rank, own_sample, linked_sample, rank_flag, packed(rank, linked_sample)},
        {0, 0, rank, later_rank, own_sample, UINT16_MAX, rank_flag, packed(rank, own_sample)},
        {IMPORTANCE_WIKI_ZERO, wiki, rank, rank, own_sample, linked_sample, wiki, 0},
        {IMPORTANCE_WIKI_ZERO, 0, rank, rank, linked_sample, own_sample, rank_flag, packed(rank, own_sample)},
    };
    for (const auto& c : cases) {
        const auto columns = search_importance::linked(c.own_wiki, c.own_rank, c.own_pixel,
                                                       c.linked_wiki, c.linked_rank, c.linked_pixel);
        CHECK_EQ(columns.shipped, c.shipped);
        CHECK_EQ(columns.raster, c.raster);
    }
}
