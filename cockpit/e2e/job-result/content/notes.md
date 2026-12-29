# What changed on the membership page

The old page was a price table with three PDF order forms. The new one puts the plan most visitors buy in the middle and lets them choose it on the page.

## Decisions

| Question | Choice | Why |
| --- | --- | --- |
| Which plan leads? | Family | 61% of last year's sales |
| Monthly or yearly first? | Yearly | Two months free, fewer cancellations |
| Where do questions go? | Under the plans | The front desk gets the same three every day |

## How to change a price

1. Edit `src/content/plans.json`.
2. Run `npm run check:prices`. It compares the page with the shop.
3. Open a pull request.

> The Patron plan's guest evening is still called "behind the scenes" in the shop. Someone should pick one name.
