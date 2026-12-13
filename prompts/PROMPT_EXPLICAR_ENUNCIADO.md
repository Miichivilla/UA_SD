# Prompt: explicar el enunciado de la Release 2

## Archivos adjuntos

- Enunciado de la Release 2 (PDF).
- Guía de corrección de la práctica.

## Prompt

Te paso el enunciado de la Release 2 de la práctica WaterManagement de Sistemas Distribuidos.
Antes de empezar a programar quiero entender bien qué se pide y cómo tiene que funcionar el sistema.

Explícame el enunciado en lenguaje sencillo, siguiendo este orden:

1. **Idea general:** qué añade la Release 2 respecto a la Release 1 y qué significa aplicar
   una arquitectura SOA con servicios REST.
2. **Módulos nuevos** (WM_Registry, WM_W, API_Central y Front): para qué sirve cada uno,
   con quién se comunica y por qué canal (REST, sockets, Kafka).
3. **Cambios en los módulos que ya existían** (Central, Monitor, Engine y FO): qué tiene que
   hacer cada uno de nuevo y qué se queda igual.
4. **Seguridad:** qué se pide exactamente en cada uno de los tres pilares (canal cifrado,
   autenticación y auditoría), qué es obligatorio y qué es opcional.
5. **Flujo completo de una estación de riego:** desde que se da de alta en el Registry hasta
   que riega con los mensajes cifrados, y qué pasa si la Central revoca sus claves.
6. **Flujo de una alerta climática:** desde que WM_W consulta OpenWeather hasta que la estación
   queda fuera de servicio y se restaura, incluido qué pasa si estaba regando.
7. **Despliegue:** qué va en la nube y qué en cada PC del laboratorio, y por qué.
8. **Entregables:** qué tiene que llevar la memoria y qué pasa con el uso de IA.
9. **Puntos que se suelen malinterpretar o pasar por alto** al leer el enunciado.

Para cada apartado, relaciónalo con lo que se va a comprobar en la guía de corrección, para
saber qué tiene que poder demostrarse en la defensa. Si algo del enunciado es ambiguo,
dímelo y explica las interpretaciones posibles en vez de elegir una sin avisar.
