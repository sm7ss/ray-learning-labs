# 🚀 Ray Learning Labs

[![Ray](https://img.shields.io/badge/Ray-Distributed__Computing-blue.svg)](https://ray.io/)
[![Polars](https://img.shields.io/badge/Polars-Fast__DataFrames-red.svg)](https://pola.rs/)
[![Pydantic](https://img.shields.io/badge/Pydantic-Data__Validation-green.svg)](https://pydantic-docs.helpmanual.io/)
[![Python](https://img.shields.io/badge/Python-3.8+-yellow.svg)](https://www.python.org/)
[![License](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

Una colección de ejercicios avanzados que documentan mi dominio de **computación distribuida con Ray**, integrando Polars para procesamiento ultra-rápido y Pydantic para validación robusta de datos.

## 📚 Mi Progreso con Computación Distribuida

Este repositorio muestra mi journey en el dominio de **Ray** para escalar procesamiento de datos, desde distribuciones básicas hasta feature engineering y joins optimizados en arquitecturas distribuidas.

## 🏗️ Estructura del Repositorio

### 🔥 **01 - Data Distribution**
| Ejercicio              | Tecnologías                 | Conceptos Aprendidos                                     |
|------------------------|-----------------------------|----------------------------------------------------------|
| **`DataDistribution`** | Ray, Polars, Pydantic, YAML | Distribución de datos, escalado, validación multi-modelo |

### ⚡ **02 - Distributed Joins**  
| Ejercicio  | Tecnologías                     | Conceptos Aprendidos                                  |
|------------|---------------------------------|-------------------------------------------------------|
| **`Join`** | Ray, Polars, PyArrow, YAML/TOML | Joins distribuidos, filtrado, optimización de memoria |

### 🎯 **03 - Feature Engineering Distribuido**
| Ejercicio           | Tecnologías          | Conceptos Aprendidos                                    |
|---------------------|----------------------|---------------------------------------------------------|
| **`FeDistribuido`** | Ray, Polars, PyArrow | Feature engineering a escala, rolling windows, rankings |

---

## 🎯 Habilidades y Patrones Dominados

### 🚀 **Computación Distribuida con Ray**

```python
# Inicialización optimizada de cluster Ray
ray.init(num_cpus=4, object_store_memory=int(memory_limit.replace("GB", "")) * 1e9)

# Procesamiento distribuido con map_batches
ds.map_batches(
    lambda batch: self.get_table(df_arrow=batch),
    batch_size=self.config_compute.chunk_size,
    batch_format="pyarrow"
)
```

### 📊 **Integración Polars + Ray**

```python
# Conversión eficiente entre Polars y Arrow
df_polars = pl.from_arrow(table)
df_transformer = df_polars.lazy().with_columns(lista_expresiones)
return df_transformer.collect(engine='streaming').to_arrow()
```

### 🛡️ **Validación Avanzada con Pydantic**

```python
class ValidadorCompute(BaseModel): 
    use_ray: bool
    chunk_size: int = Field(gt=1000)
    streaming: bool 
    memory_limit: str = Field(pattern=r'^\d+[MG]B$')
    partition_by: List[str] = Field(max_length=1)
```

## 🚀 Ejemplos de Implementación

### 🔥 **Distribución de Datos con Escalado**

```python
def get_table(self, table: pa.Table) -> pa.Table:
    # Procesamiento distribuido con Polars
    df_polars = pl.from_arrow(table)
    df_transformer = df_polars.lazy().with_columns(lista_expresiones)
    return df_transformer.collect(engine='streaming').to_arrow()

# Ejecución distribuida
ray_transform = ds.map_batches(
    lambda partition: self.get_table(table=partition), 
    batch_format='pyarrow'
)
```

### ⚡ **Joins Distribuidos Optimizados**

```python
def join_data(self, frame_1, frame_2) -> Union[pl.LazyFrame, ray.data.Dataset]:
    if self.config_compute.use_ray: 
        # Join distribuido con Ray
        return frame_1.join(frame_2, on=[join_column], num_partitions=4, join_type=join_type)
    else:
        # Join local con Polars
        return frame_1.join(frame_2, on=join_column, how=join_type)
```

### 🎯 **Feature Engineering a Escala**

```python
def rolling_data(self, col: str, window: int, lag: int) -> pl.Expr: 
    return pl.col(col).rolling_sum(window).shift(lag).alias(f'Rolling_{col}')

def rank_data(self, col: str, metodo: str) -> pl.Expr: 
    return pl.col(col).rank(method=metodo).alias(f'Rank_{col}')
```

## 📦 Instalación y Uso

### **Requisitos**

```bash 
# requirements.txt
ray>=2.0.0
polars>=0.19.0
pydantic>=2.0.0
pyarrow>=12.0.0
pyyaml>=6.0
tomli>=2.0.0
```

### **Ejecutar un Ejercicio**

```bash 
# Clonar el repositorio
git clone https://github.com/sm7ss/ray-learning-labs.git
cd ray-learning-labs

# Instalar dependencias
pip install -r requirements.txt

# Ejecutar distribución de datos
cd 01-data-distribution
python -c "
from DataDistribution import Pipeline
pipeline = Pipeline('config.yaml')
pipeline.pipeline()
print('Procesamiento distribuido completado!')
"
```

## 🛠 Arquitectura y Tecnologías

| Tecnología	| Versión |	Propósito                          |
|---------------|---------|------------------------------------|
| **Ray**	    | 2.0+	  | Computación distribuida y paralela |
| **Polars**	| 0.19+	  | Procesamiento rápido de datos      |
| **PyArrow**	| 12.0+	  | Intercambio eficiente de datos     |
| **Pydantic**	| 2.0+	  | Validación de configuraciones      |
| **Python**	| 3.8+	  | Lenguaje base con type hints       |

## 🔍 Patrones de Computación Distribuida

### **1. Data Distribution Patterns**

- Map-Reduce con Ray Data API
- Batch processing optimizado
- Memory management distribuido
- Schema validation en cluster

### **2. Hybrid Processing**

- Ray + Polars integration
- Local vs Distributed execution modes
- Arrow format for zero-copy operations
- Streaming processing support

### **3. Optimization Techniques**

- Chunk size tuning
- Partition strategies
- Memory limits configuration
- CPU allocation optimization

## 📈 Casos de Uso Implementados

### 🔧 **Procesamiento Distribuido de Datos**

- Distribución de datasets grandes
- Transformaciones paralelizadas
- Escalado automático de recursos

### 📊 **Feature Engineering a Escala**

- Rolling statistics distribuidos
- Cumulative operations
- Ranking y normalización
- Window functions optimizadas

### ⚡ **Joins y Agregaciones**

- Joins entre datasets distribuidos
- Filtrado y transformación
- Agregaciones paralelizadas
- Optimización de memoria

## 🎯 Configuración y Validación

### **YAML/TOML Configuration**

```yaml 
compute:
  use_ray: true
  chunk_size: 10000
  streaming: true
  memory_limit: "2GB"
  partition_by: ["user_id"]

etl:
  input_path: "data.csv"
  output_path: "processed_data"
  feature_columns: ["age", "value"]
  window_sizes: [3, 7]
  lags: [1, 2]
```

### **Validación Robusta**

```python 
@model_validator(mode='after')
def validacion_columnas(self): 
    schema = pl.scan_csv(self.input_path).collect_schema()
    for col in self.feature_columns: 
        if col not in schema: 
            raise ValueError(f'La columna {col} no existe')
    return self
```

## 🤝 Contribución

¡Las contribuciones son bienvenidas! Si tienes ideas para nuevos patrones de computación distribuida:

1. Fork el proyecto
2. Crea una rama para tu feature (git checkout -b feature/nuevo-patron)
3. Commit tus cambios (git commit -m 'Agregar nuevo patrón distribuido')
4. Push a la rama (git push origin feature/nuevo-patron)
5. Abre un Pull Request

## 👩‍💻 Sobre Mi Journey con Ray

Este repositorio documenta mi progreso en el dominio de computación distribuida con Ray, mostrando cómo integré estas técnicas avanzadas con Polars y Pydantic para crear pipelines de data engineering altamente escalables y robustos.

**¿Preguntas o sugerencias?** ¡No dudes en abrir un issue!
