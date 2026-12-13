# Prompt: avisar de fallos en el código (sin corregirlos)

## Archivos adjuntos

- Zip del proyecto con mis cambios (sin `.git`, certificados, bases de datos ni `.env`).

## Prompt

Te paso el código del proyecto WaterManagement (Release 2). Mi parte son las carpetas
`WM_WS` (Monitor y Engine), `WM_W` y `API_Central`, más el `wm_common.py` que compartimos.

Quiero que revises el código y me **avises** de los fallos, pero **sin corregirlos**:
los quiero arreglar yo para entender qué estaba mal.

Para cada fallo dime:

1. **Archivo y línea** (o entre qué funciones está).
2. **Qué pasa:** si impide arrancar el programa (error de sintaxis, import que falta,
   función que no existe), si arranca pero no funciona (por ejemplo, un mensaje que no se
   cifra o un dato que no llega), o si es un detalle menor.
3. **Por qué ocurre**, en una o dos frases.
4. **Cómo comprobarlo** yo mismo (qué ejecutar o qué mirar).

Ordénalos de más grave a menos grave. Revisa en especial:

- Que `wm_common.py` sea idéntico en todas las carpetas y que tenga todo lo que importan
  los módulos.
- Que el Monitor y el Engine sigan el protocolo de la Central (tramas, PING con la clave,
  respuestas REVOKED y EXPIRED).
- Que todos los mensajes del Engine a la Central vayan cifrados.
- Que la sangría no haya metido una función dentro de otra.
- Que no falten archivos para desplegar (Dockerfile, requirements.txt).

Si algo está bien, dímelo también, para saber qué no tengo que tocar.
