# Prompts de la Release 2

Herramienta: Claude (Anthropic), en un proyecto con el enunciado de la Release 2, la guía de corrección,
el ejemplo de sockets seguros de la asignatura, el tutorial de API REST y el código de la Release 1.

## Instrucciones del proyecto

```text
Debes tener en cuenta siempre la guia de correcion que te paso, y el enunciado con los cambios que pide.
```

## Prompt 1: implementar la Release 2

```text
Sabiendo que el codigo que te paso funciona correctamente, realiza los cambios necesarios que te pide el
enunciado para completar la practica, tambien te he pasado un ejemplo de sockets seguros de python.
Te aviso que ya he realizado el tutorial servicios web API REST y me funciona correctamente.
```

## Decisiones tomadas a partir de ese prompt (para explicarlas en la memoria)

- Se mantiene Python para todos los módulos (como la Release 1) y Node.js para el Front, como recomienda el enunciado.
- API_Central es un servicio aparte que habla con WM_Central solo por Kafka, para que su caída no afecte al riego.
- Sockets seguros con `ssl` siguiendo el ejemplo de la asignatura (certificado autofirmado generado al arrancar).
- Cifrado simétrico de los mensajes Kafka con Fernet y una clave distinta por WS.
- Auditoría en fichero JSON Lines y en SQLite.

## Prompt 2: integrar las correcciones de la Release 1

```text
he realizado cambios en la version Release1, antes de aplicar todo estos cambios que me has dicho, como te lo
paso para que trabajes sobre lo que he corregido de mi proyecto antes de implementar todo lo que me has dado
```

```text
[zip del proyecto] realice cambios en FO para poder parar, reanular y finalizar un cambio, tambien cambie algo
en el resto de archivos para poder hacer todo eso.
```

Se integraron en la Release 2 los cambios de parar / reanudar / finalizar riego (FO, Central, Engine y panel),
el consumidor con `assign` (`owned_consumer`) y los cambios de títulos. Las órdenes PAUSE / RESUME / STOP
del FO viajan en claro (los FO no cifran), pero las órdenes a la WS y sus confirmaciones PAUSED / RESUMED van
cifradas con la clave de la WS, y todo queda en el registro de auditoría.
