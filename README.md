# Alert engine

Solution for the [Twelve Data backend track](https://github.com/twelvedata/hackathon-backend). Work in progress.

## Run

    cp .env.example .env   # fill in the API key and eval token
    make run               # http://localhost:8080/health
    make check             # gofmt, vet, race tests

## Public evals

    python3 evals/run_evals.py --cases evals/public_cases.json --url http://localhost:8080
