from flask import request, abort, current_app

from utils.utils import get_secret

def authenticate_request():
    """
    Esta función se utiliza para verificar que una solicitud de la API incluye una clave de API válida 
    en los headers de la solicitud. Si la clave no está presente o no coincide con la clave de API 
    almacenada, se rechaza la solicitud con un código de estado HTTP 401 (Unauthorized).

    Args:
    ---------
        Ninguno: La función obtiene la clave de API directamente de los headers de la solicitud.

    Returns:
    ---------
        None: Si la clave de API es válida, no se retorna ningún valor. La función aborta la solicitud 
              si la clave no es válida.
    """
    API_KEY = get_secret( current_app.config.get("API_KEY_PROV") )
    # Obtener la API Key desde los headers de la solicitud
    header_key = request.headers.get('Authorization')
    api_key = header_key if header_key is not None else request.args.get('api_key')
    
    if api_key and api_key == API_KEY:
        return
    
    abort(401, description="Unauthorized: Invalid API Key")
