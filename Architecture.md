
 ## Architecture ##

Following diagram shows the high level architecture of this project.

```mermaid
flowchart TD

    %% Top
    Requests["Requests"] --> APIRouter["API Router<br/>Nginx (reverse proxy)"]

    %% Services
    subgraph Services["Services"]
        Ingest["Ingest"]
        Readmodel["Readmodel"]
        Policy["Policy"]
        Supervisor["Supervisor"]
    end

    APIRouter --> Ingest
    APIRouter --> Readmodel
    APIRouter --> Policy

    %% Event Bus → services interaction
    Ingest --- EventBus["Event Bus (Kafka)"]
    Readmodel --- EventBus
    Policy --- EventBus
    Supervisor --- EventBus

    %% Repositories connected to services directly
    Repos["Read/Write Repositories"]
    Ingest --> Repos
    Readmodel --> Repos
    Policy --> Repos

    %% Redis
    Cache["Cache (Redis)"]
    Policy --> Cache

    %% Mock service
    Mock["Mock Service"]
    Supervisor --> Mock


```