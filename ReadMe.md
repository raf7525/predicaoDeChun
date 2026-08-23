# predicaoDeChurn — Guia Base do Projeto

## O que é Predição de Churn?

**Churn** é quando um cliente para de usar/comprar na plataforma.
A **predição de churn** é um modelo de machine learning que analisa o comportamento do usuário
(log de ações, frequência de compras, tempo sem login, abandono de carrinho, etc.)
para **prever quais clientes têm alta probabilidade de abandonar a plataforma** antes que isso aconteça,
permitindo ações de retenção (cupons, emails, notificações).

---

## Stack

| Camada | Tecnologia | Papel |
|---|---|---|
| E-commerce core | **Django + DRF** | Produtos, pedidos, usuários, autenticação |
| API de predição | **FastAPI** | Expõe score de churn por usuário |
| Event bus / Log | **Kafka** | Captura cada ação do usuário como evento |
| Feature engineering | **pandas / numpy** | Transforma eventos em features para o modelo |
| Modelo ML | **scikit-learn** | Classificação de churn (RandomForest, XGBoost, etc.) |
| Versionamento ML | **MLflow** | Rastreia experimentos e serve o modelo treinado |
| Orquestração local | **Docker Compose** | Sobe todos os serviços juntos |

---

## Arquitetura — Monorepo Modular

```
predicaoDeChurn/
├── services/
│   ├── ecommerce/                  ← Django (e-commerce core)
│   │   ├── domain/
│   │   │   ├── orders/
│   │   │   │   ├── entities.py         # Order, OrderItem
│   │   │   │   ├── value_objects.py    # Money, Address
│   │   │   │   ├── repository.py       # IOrderRepository (interface)
│   │   │   │   └── events.py           # OrderPlacedEvent
│   │   │   ├── products/
│   │   │   │   ├── entities.py
│   │   │   │   ├── value_objects.py
│   │   │   │   └── repository.py
│   │   │   └── customers/
│   │   │       ├── entities.py
│   │   │       ├── value_objects.py
│   │   │       └── repository.py
│   │   ├── application/
│   │   │   ├── orders/
│   │   │   │   ├── commands.py         # PlaceOrderCommand
│   │   │   │   └── handlers.py         # PlaceOrderHandler
│   │   │   └── customers/
│   │   ├── infrastructure/
│   │   │   ├── django_orm/             # implementações concretas dos repositories
│   │   │   └── kafka/                  # publica eventos no Kafka
│   │   ├── api/                        # views DRF
│   │   └── manage.py
│   │
│   └── churn_ml/                   ← FastAPI (predição de churn)
│       ├── domain/
│       │   └── churn/
│       │       ├── entities.py         # ChurnScore, UserBehavior
│       │       └── repository.py       # IChurnModelRepository
│       ├── application/
│       │   └── predict_churn.py        # use case de predição
│       ├── infrastructure/
│       │   ├── kafka/                  # consome eventos do Kafka
│       │   │   └── consumer.py
│       │   └── mlflow/                 # carrega modelo treinado
│       │       └── model_loader.py
│       └── main.py                     # FastAPI app
│
├── ml/                             ← Treino e experimentos (offline)
│   ├── notebooks/                      # exploração e EDA
│   ├── pipelines/
│   │   ├── feature_engineering.py      # agrega eventos → features
│   │   └── train.py                    # treina e loga no MLflow
│   └── models/                         # artefatos salvos pelo MLflow
│
├── shared/
│   └── events/                     ← schemas dos eventos Kafka (compartilhado)
│       └── schemas.py
│
├── docker-compose.yml
└── pyproject.toml
```

---

## Arquitetura DDD — Bounded Contexts

```
┌─────────────────────┐        Domain Events (Kafka)       ┌──────────────────────┐
│   E-commerce Core   │ ─────────────────────────────────► │    Churn ML Service  │
│   (Django)          │                                     │    (FastAPI)         │
│                     │  user.login                         │                      │
│  - Catalog          │  user.cart.add                      │  - Consome eventos   │
│  - Orders           │  user.cart.abandon                  │  - Agrega features   │
│  - Customers        │  order.placed                       │  - Aplica modelo     │
│  - Auth             │  user.inactive                      │  - Retorna score     │
└─────────────────────┘                                     └──────────────────────┘
```

---

## Padrões de Projeto com DDD

### Fase 1 — Comece com estes (essenciais)

#### Repository Pattern
Abstrai o acesso ao banco de dados. O domínio nunca fala com o ORM diretamente.
```python
# domain/orders/repository.py
from abc import ABC, abstractmethod
from .entities import Order

class IOrderRepository(ABC):
    @abstractmethod
    def find_by_id(self, order_id: str) -> Order: ...

    @abstractmethod
    def save(self, order: Order) -> None: ...
```

#### Domain Events
Cada ação relevante do usuário vira um evento publicado no Kafka.
```python
# domain/orders/events.py
from dataclasses import dataclass
from datetime import datetime

@dataclass
class OrderPlacedEvent:
    order_id: str
    customer_id: str
    total: float
    occurred_at: datetime
```

#### Value Objects
Objetos imutáveis sem identidade — encapsulam regras de validação.
```python
# domain/orders/value_objects.py
from dataclasses import dataclass

@dataclass(frozen=True)
class Money:
    amount: float
    currency: str = "BRL"

    def __post_init__(self):
        if self.amount < 0:
            raise ValueError("Valor não pode ser negativo")
```

---

### Fase 2 — Adicione quando necessário

| Padrão | Quando adicionar |
|---|---|
| **CQRS** | Quando queries de relatório/predição começarem a impactar a escrita |
| **Factory** | Quando a criação de um Aggregate (ex: Order) ficar com muita lógica complexa |
| **Unit of Work** | Quando precisar garantir consistência entre múltiplos Repositories numa transação |

---

## Fluxo de Churn — passo a passo

```
1. Usuário age no Django        → OrderPlacedEvent, CartAbandonedEvent, UserLoginEvent
2. Django publica no Kafka      → tópico correspondente ao evento
3. FastAPI consome do Kafka     → acumula eventos por usuário
4. Feature engineering          → dias_desde_ultima_compra, taxa_abandono_carrinho, etc.
5. Modelo scikit-learn          → predict_proba([features]) → score entre 0 e 1
6. Resultado armazenado         → score de churn por customer_id
7. Ação de retenção             → cupom, email, notificação push (se score > threshold)
```

---

## Features do modelo de Churn (exemplos)

| Feature | Descrição |
|---|---|
| `days_since_last_purchase` | Dias desde a última compra |
| `days_since_last_login` | Dias desde o último login |
| `cart_abandon_rate` | % de carrinhos abandonados nos últimos 30 dias |
| `avg_order_value_trend` | Tendência do ticket médio (subindo ou caindo) |
| `purchase_frequency_30d` | Número de compras nos últimos 30 dias |
| `support_tickets_count` | Número de reclamações/devoluções |
| `email_open_rate` | Taxa de abertura de emails de marketing |

---

## Próximos passos sugeridos

- [ ] Configurar o `docker-compose.yml` com Django, FastAPI, Kafka e MLflow
- [ ] Modelar as entidades do domínio `Customer` e `Order`
- [ ] Implementar o producer Kafka no Django (publica eventos)
- [ ] Implementar o consumer Kafka no FastAPI (consome eventos)
- [ ] Criar o pipeline de feature engineering em `ml/pipelines/`
- [ ] Treinar o primeiro modelo baseline com scikit-learn e logar no MLflow
- [ ] Expor endpoint `GET /churn/score/{customer_id}` no FastAPI

