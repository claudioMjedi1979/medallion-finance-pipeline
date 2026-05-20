"""
Data Generator — Medallion Finance Pipeline
Generates fictitious financial data: clients, accounts and transactions.
All data is 100% synthetic — no real personal information.
"""

import random
import uuid
from datetime import datetime, timedelta
from faker import Faker
import pandas as pd
import json

fake = Faker('pt_BR')
random.seed(42)

# ── CONFIG ────────────────────────────────────────────────────────────────────
N_CLIENTS      = 500
N_ACCOUNTS     = 700
N_TRANSACTIONS = 10_000
START_DATE     = datetime(2024, 1, 1)
END_DATE       = datetime(2024, 12, 31)

ACCOUNT_TYPES   = ['CORRENTE', 'POUPANCA', 'SALARIO', 'INVESTIMENTO']
ACCOUNT_STATUS  = ['ATIVA', 'INATIVA', 'BLOQUEADA']
TX_TYPES        = ['PIX', 'TED', 'DOC', 'BOLETO', 'CARTAO_CREDITO', 'CARTAO_DEBITO', 'SAQUE', 'DEPOSITO']
TX_STATUS       = ['APROVADA', 'REJEITADA', 'PENDENTE', 'CANCELADA']
SEGMENTS        = ['VAREJO', 'PRIME', 'PRIVATE', 'PJ']
STATES          = ['SP', 'RJ', 'MG', 'RS', 'PR', 'SC', 'BA', 'GO', 'DF', 'PE']


def random_date(start: datetime, end: datetime) -> datetime:
    delta = end - start
    return start + timedelta(seconds=random.randint(0, int(delta.total_seconds())))


def generate_clients() -> pd.DataFrame:
    """Generate fictitious client data."""
    clients = []
    for _ in range(N_CLIENTS):
        birth = fake.date_of_birth(minimum_age=18, maximum_age=75)
        clients.append({
            "client_id":       str(uuid.uuid4()),
            "name":            fake.name(),
            "cpf":             fake.cpf(),
            "email":           fake.email(),
            "phone":           fake.phone_number(),
            "birth_date":      birth.isoformat(),
            "state":           random.choice(STATES),
            "city":            fake.city(),
            "segment":         random.choice(SEGMENTS),
            "credit_score":    random.randint(300, 1000),
            "monthly_income":  round(random.uniform(1500, 50000), 2),
            "created_at":      random_date(START_DATE - timedelta(days=365*3), START_DATE).isoformat(),
            "is_active":       random.choices([True, False], weights=[85, 15])[0],
            # Introduce some quality issues for Silver to fix
            "gender":          random.choice(['M', 'F', 'NI', None, '']),
        })
    return pd.DataFrame(clients)


def generate_accounts(clients_df: pd.DataFrame) -> pd.DataFrame:
    """Generate fictitious account data linked to clients."""
    accounts = []
    client_ids = clients_df['client_id'].tolist()

    for _ in range(N_ACCOUNTS):
        open_date = random_date(START_DATE - timedelta(days=365*2), END_DATE)
        status = random.choices(ACCOUNT_STATUS, weights=[75, 15, 10])[0]
        accounts.append({
            "account_id":     str(uuid.uuid4()),
            "client_id":      random.choice(client_ids),
            "account_number": fake.numerify(text="####-#"),
            "agency":         fake.numerify(text="####"),
            "account_type":   random.choice(ACCOUNT_TYPES),
            "status":         status,
            "balance":        round(random.uniform(-500, 100_000), 2),
            "limit_credit":   round(random.uniform(0, 30_000), 2),
            "opened_at":      open_date.isoformat(),
            "closed_at":      random_date(open_date, END_DATE).isoformat() if status == 'INATIVA' else None,
            "created_at":     open_date.isoformat(),
            # Introduce duplicate for Silver dedup test
            "_is_duplicate":  random.random() < 0.02,
        })

    # Add a few intentional duplicates
    dupes = [a for a in accounts if a['_is_duplicate']]
    for d in dupes[:10]:
        dupe = d.copy()
        dupe['account_id'] = d['account_id']  # same ID = duplicate
        accounts.append(dupe)

    df = pd.DataFrame(accounts).drop(columns=['_is_duplicate'])
    return df


def generate_transactions(accounts_df: pd.DataFrame) -> pd.DataFrame:
    """Generate fictitious financial transactions."""
    transactions = []
    account_ids = accounts_df['account_id'].tolist()

    for _ in range(N_TRANSACTIONS):
        tx_date   = random_date(START_DATE, END_DATE)
        tx_type   = random.choice(TX_TYPES)
        status    = random.choices(TX_STATUS, weights=[80, 10, 7, 3])[0]
        amount    = round(random.uniform(1, 50_000), 2)

        # Business rule: PIX limit is R$20k per transaction
        if tx_type == 'PIX':
            amount = min(amount, 20_000)

        transactions.append({
            "transaction_id":       str(uuid.uuid4()),
            "account_id":           random.choice(account_ids),
            "destination_account":  str(uuid.uuid4()) if tx_type in ['PIX', 'TED', 'DOC'] else None,
            "transaction_type":     tx_type,
            "amount":               amount,
            "currency":             "BRL",
            "status":               status,
            "description":          fake.sentence(nb_words=4),
            "transaction_date":     tx_date.isoformat(),
            "processing_date":      (tx_date + timedelta(hours=random.randint(0, 48))).isoformat(),
            "channel":              random.choice(['APP', 'WEB', 'ATM', 'AGENCIA', 'TELEFONE']),
            "ip_address":           fake.ipv4() if random.random() > 0.3 else None,
            "device_id":            str(uuid.uuid4()) if random.random() > 0.4 else None,
            "is_fraud_flag":        random.random() < 0.02,  # 2% fraud rate
            "created_at":           tx_date.isoformat(),
            # Introduce some nulls and quality issues
            "merchant_category":    random.choice(['ALIMENTACAO', 'TRANSPORTE', 'SAUDE',
                                                   'EDUCACAO', 'LAZER', None]),
        })

    return pd.DataFrame(transactions)


def generate_all(output_dir: str = "data/raw"):
    """Generate all datasets and save as CSV."""
    import os
    os.makedirs(output_dir, exist_ok=True)

    print("Generating clients...")
    clients = generate_clients()
    clients.to_csv(f"{output_dir}/clients.csv", index=False)
    print(f"  {len(clients)} clients generated")

    print("Generating accounts...")
    accounts = generate_accounts(clients)
    accounts.to_csv(f"{output_dir}/accounts.csv", index=False)
    print(f"  {len(accounts)} accounts generated")

    print("Generating transactions...")
    transactions = generate_transactions(accounts)
    transactions.to_csv(f"{output_dir}/transactions.csv", index=False)
    print(f"  {len(transactions)} transactions generated")

    # Summary
    summary = {
        "generated_at": datetime.now().isoformat(),
        "clients":      len(clients),
        "accounts":     len(accounts),
        "transactions": len(transactions),
        "date_range":   {"start": START_DATE.isoformat(), "end": END_DATE.isoformat()},
        "quality_issues_introduced": {
            "null_gender":         int(clients['gender'].isna().sum()),
            "empty_gender":        int((clients['gender'] == '').sum()),
            "duplicate_accounts":  int(accounts.duplicated('account_id').sum()),
            "null_ip":             int(transactions['ip_address'].isna().sum()),
            "fraud_flagged":       int(transactions['is_fraud_flag'].sum()),
        }
    }
    with open(f"{output_dir}/generation_summary.json", "w") as f:
        json.dump(summary, f, indent=2, ensure_ascii=False)

    print(f"\nSummary saved to {output_dir}/generation_summary.json")
    return clients, accounts, transactions


if __name__ == "__main__":
    generate_all()
