from django.http import HttpResponse


def index(request):
    return HttpResponse("Catálogo funcionando!")
