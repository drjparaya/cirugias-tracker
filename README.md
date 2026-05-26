# Cirugias Tracker

Suite de scripts Python para extraer y consolidar informacion quirurgica desde un sistema clinico hospitalario web, con foco en:

- seguimiento personal de cirugias por medico
- estadisticas anuales por equipo quirurgico
- construccion de cohortes hospitalarias a partir de cirugias y movimientos de cama

## Scripts incluidos

- `CIRUGIAS_TRACKER.py`
  Busca todas las cirugias donde un medico configurado aparece como cirujano o ayudante.
- `NEUROCIRUGIA_2025_ESTADISTICA.py`
  Descarga y consolida todas las cirugias 2025 del equipo de Neurocirugia.
- `NEUROCIRUGIA_2025_COHORTE_HOSPITALARIA.py`
  Construye una cohorte hospitalaria 2025 de Neurocirugia cruzando pabellon, gestion de cama y ficha.
- `NEURORRADIOLOGIA_INTERVENCIONAL_2025_ESTADISTICA.py`
  Descarga y consolida todas las cirugias 2025 del equipo de Neurorradiologia Intervencional.
- `NEURORRADIOLOGIA_INTERVENCIONAL_2025_COHORTE_HOSPITALARIA.py`
  Construye una cohorte hospitalaria 2025 del equipo de Neurorradiologia Intervencional.
- `NEUROCIRUGIA_2025_DATOS_CRUDOS_TIEMPOS_HOSPITALIZACION.py`
  Libreria/base de scraping clinico usada por los scripts de cohorte.

## Importante

- Este repositorio esta pensado para uso autorizado en redes internas del hospital.
- No incluye credenciales, archivos de salida, datos de pacientes ni secretos.
- Debes configurar tus propias variables de entorno o un archivo `.env`.

## Configuracion

1. Crea un entorno virtual.
2. Instala dependencias:

```bash
pip install -r requirements.txt
```

3. Copia `.env.example` a `.env` y completa tus valores.

## Variables de entorno

- `CENSO_USERNAME`
- `CENSO_PASSWORD`
- `CIRUGIAS_TRACKER_NAME`
- `CIRUGIAS_TRACKER_RUT`

## Ejemplos de uso

### Tracker personal

```bash
python3 CIRUGIAS_TRACKER.py
```

### Estadistica Neurocirugia 2025

```bash
python3 NEUROCIRUGIA_2025_ESTADISTICA.py
```

### Cohorte hospitalaria Neurocirugia 2025

```bash
python3 NEUROCIRUGIA_2025_COHORTE_HOSPITALARIA.py
```

### Estadistica Neurorradiologia Intervencional 2025

```bash
python3 NEURORRADIOLOGIA_INTERVENCIONAL_2025_ESTADISTICA.py
```

### Cohorte hospitalaria Neurorradiologia Intervencional 2025

```bash
python3 NEURORRADIOLOGIA_INTERVENCIONAL_2025_COHORTE_HOSPITALARIA.py
```

## Notas

- Los scripts usan reanudacion por archivos parciales y progreso guardado.
- Algunos endpoints y flujos son especificos del sistema clinico objetivo.
- Si un reporte devuelve errores del servidor o rangos vacios, los scripts intentan continuar y registrar el problema.
