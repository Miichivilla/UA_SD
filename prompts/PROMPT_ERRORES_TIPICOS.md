# Prompt: errores típicos y cosas a tener en cuenta

## Archivos adjuntos

- Enunciado de la Release 2 (PDF).
- Zip del proyecto.

## Prompt

Estoy terminando la Release 2 de la práctica WaterManagement (Python, Kafka, sockets, TLS,
cifrado simétrico, APIs REST, despliegue en Railway y en dos PCs del laboratorio con Docker).

Hazme una lista de los errores típicos que suelen aparecer en este tipo de proyecto y de las
cosas que hay que tener en cuenta antes de entregar. Organízala por temas:

1. **Código compartido:** archivos copiados en varias carpetas que tienen que ser idénticos
   (como `wm_common.py`), imports que faltan, clases o funciones con el cuerpo vacío,
   sangría incorrecta que mete una función dentro de otra.
2. **Seguridad:** certificados autofirmados, verificación del certificado del servidor,
   mensajes que se envían sin cifrar, claves que se guardan o se imprimen en claro,
   secretos que acaban subidos a GitHub.
3. **Dependencias y Docker:** librerías que faltan en `requirements.txt`, módulos que no
   tienen Dockerfile, `localhost` dentro de un contenedor, volúmenes para no perder datos.
4. **Git:** ramas que divergen, conflictos al hacer `pull`, qué es *Current* y qué es
   *Incoming*, archivos borrados en una rama y modificados en otra, `git add -A` con marcas
   de conflicto, commits con el mensaje vacío.
5. **Railway:** rama desde la que despliega cada servicio, variables de entorno, proxies TCP
   frente a dominios públicos, cómo comprobar que todo se ha desplegado bien.
6. **Requisitos del enunciado que se suelen olvidar:** denegación a una WS no registrada,
   revocación de claves desde la Central, riego que termina con normalidad ante una alerta
   climática, cambiar ciudades sin reiniciar, campos de la auditoría, prompts de IA en la memoria.
7. **Defensa:** preguntas que suelen hacer (por qué ese cifrado, cómo funciona RSA, qué pasa
   si cae un servicio) y cómo demostrar cada requisito en pocos minutos.

Para cada punto, dime cómo detectarlo (qué comando, qué mensaje de error o qué comprobar)
y cómo evitarlo. No cambies el código: solo quiero la lista para revisarlo yo.
