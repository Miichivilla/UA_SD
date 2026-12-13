# Prompt: generar la memoria de la Release 2

## Archivos adjuntos

- Memoria de la Release 1 (`Memoria_WaterManagement.docx`), como modelo de estructura y estilo.
- Enunciado de la Release 2 (PDF).
- Zip del proyecto actual (rama `main`), sin `.git`, certificados, bases de datos ni ficheros con claves.
- Capturas de pantalla que ya tenemos (`capturas.docx`).
- Notas de despliegue en Railway (`Release2.docx`).

## Prompt

Necesito la memoria de la Release 2 de la práctica WaterManagement de Sistemas Distribuidos.
Tiene que seguir la misma estructura y el mismo estilo que la memoria de la Release 1 que te adjunto.

Contenido obligatorio según el enunciado: portada, informe descriptivo de los componentes,
código fuente, guía de despliegue paso a paso y capturas del funcionamiento integrado.
Si se ha usado IA, hay que incluir los prompts.

Secciones que quiero:

1. Portada (Universidad de Alicante, asignatura, curso 26/27, autores Imran Moucherif Younsi
   y Michelle Estefania Villa Pacho, grupo 8, enlace al repositorio).
2. Introducción, objetivos, planificación y reparto del trabajo entre los dos integrantes.
3. Arquitectura: un diagrama con los módulos, dónde se ejecuta cada uno (Railway, PC 1, PC 2)
   y cómo se comunican; tecnologías usadas.
4. Descripción de los componentes nuevos (WM_Registry, WM_W, API_Central, WM_Front)
   y de lo que cambia en los de la Release 1 (Central, Monitor, Engine, FO, wm_common).
5. Seguridad: canal TLS, tokens del Registry, autenticación, cifrado simétrico (justifica
   el algoritmo elegido), revocación de claves, auditoría y una explicación de cómo funciona RSA.
6. Protocolos: mensajes por sockets, topics y mensajes de Kafka, y las dos APIs REST con
   sus métodos y códigos de respuesta.
7. Tolerancia a fallos que añade la Release 2.
8. Guía de despliegue paso a paso (Railway y los dos PCs del laboratorio, Windows y Linux).
9. Explicación del código con los fragmentos más importantes de la Release 2.
10. Tabla de pruebas relacionada con los apartados del enunciado, y capturas.
11. Uso de IA (con los prompts) y conclusiones.

Reglas:

- Explica solo lo nuevo de la Release 2; lo que no cambia, menciónalo en una línea.
- Todo lo que pongas tiene que coincidir con el código del zip. No inventes funciones,
  variables ni comportamientos.
- No incluyas ninguna clave, API key ni token real: ponlos como `<API key del Registry>`.
- Usa las capturas que te paso donde encajen. Donde haga falta una que no tengo, deja una marca
  **[CAPTURA PENDIENTE: qué debe salir]** para hacerla yo después.
- Donde te falte un dato que solo sepamos nosotros (fechas, configuración de Railway que no
  ves), deja una marca **[COMPLETAR: qué falta]**.
- Solo las capturas importantes en la parte de pruebas: las que demuestran los requisitos
  del enunciado.
