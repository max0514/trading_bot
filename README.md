# trading_bot

this is a project we will be focus on creating a trading bot that automatically trade stock, by right now is still in development 

## Alpha factory (`alpha_lab/`)

Taiwan translations of the WorldQuant BRAIN alpha bank in
`/Users/max/Desktop/Alpha_Factory_db`, backtested with finlab.

```bash
/opt/homebrew/bin/python3.11 -m venv .venv
.venv/bin/pip install -r requirements-alpha.txt
.venv/bin/python run_alpha_backtest.py --list        # the 17 translated alphas
.venv/bin/python run_alpha_backtest.py --top 300 --sim
```

Needs `FINLAB_API` in `.env`. Results land in `alpha_results/`; the field map,
the substitutions made for US-only datasets, and how each alpha is scored are in
[docs/alpha_translation.md](docs/alpha_translation.md).
