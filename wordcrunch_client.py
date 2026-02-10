#!/usr/bin/env python3
"""
WordCrunch Client - Client pour attaques distribuées
"""

import argparse
import socket
import json
import threading
import time
import subprocess
import sys
import itertools
from typing import List

class WordCrunchClient:
    """Client qui reçoit du travail du serveur maître"""
    
    def __init__(self, args):
        self.args = args
        self.running = True
        self.config = None
        self.current_chunk = None
        self.aircrack_proc = None
        
    def connect_to_server(self):
        """Se connecte au serveur maître"""
        print(f"[*] Connexion au serveur {self.args.host}:{self.args.port}...")
        
        while self.running:
            try:
                self.socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                self.socket.connect((self.args.host, self.args.port))
                
                # Recevoir la configuration
                config_data = self.receive_data()
                self.config = json.loads(config_data)
                
                print(f"[+] Connecté au serveur")
                print(f"[+] Config reçue: {len(self.config['words'])} mots, "
                      f"{self.config['min_words']}-{self.config['max_words']} mots/combo")
                return True
                
            except (ConnectionRefusedError, socket.error) as e:
                print(f"[-] Échec de connexion: {e}. Nouvelle tentative dans 5s...")
                time.sleep(5)
        
        return False
    
    def receive_data(self, buffer_size=4096):
        """Reçoit des données du serveur"""
        data = b""
        while True:
            chunk = self.socket.recv(buffer_size)
            if not chunk:
                break
            data += chunk
            if len(chunk) < buffer_size:
                break
        return data.decode('utf-8')
    
    def send_request(self, request):
        """Envoie une requête au serveur"""
        try:
            self.socket.send(json.dumps(request).encode('utf-8'))
            return True
        except socket.error:
            return False
    
    def generate_combinations_for_chunk(self, chunk_start: int, chunk_end: int):
        """Génère les combinaisons pour un chunk spécifique"""
        words = self.config['words']
        min_words = self.config['min_words']
        max_words = self.config['max_words']
        separator = self.config.get('separator', '')
        
        # Calculer quelle longueur correspond à quel index
        index = chunk_start
        current_length = min_words
        
        while current_length <= max_words:
            combos_at_length = len(words) ** current_length
            
            if index < chunk_start + combos_at_length:
                # Nous avons assez de combinaisons à cette longueur
                remaining = chunk_end - index
                combos_to_generate = min(remaining, combos_at_length - (index - chunk_start))
                
                # Générer les combinaisons spécifiques
                for i in range(combos_to_generate):
                    # Convertir l'index en combinaison
                    combo_idx = index + i
                    result = []
                    temp_idx = combo_idx
                    
                    for j in range(current_length):
                        temp_idx, char_idx = divmod(temp_idx, len(words))
                        result.append(words[char_idx])
                    
                    # Inverser et joindre
                    yield separator.join(reversed(result))
                
                index += combos_to_generate
                
                if index >= chunk_end:
                    return
                
            else:
                index += combos_at_length
            
            current_length += 1
    
    def run_aircrack(self, chunk_start: int, chunk_end: int):
        """Exécute aircrack-ng avec les combinaisons du chunk"""
        print(f"[*] Démarrage aircrack-ng pour chunk {chunk_start}-{chunk_end}")
        
        # Préparer les arguments aircrack-ng
        cmd = ['aircrack-ng']
        
        # Ajouter les arguments supplémentaires
        if self.args.aircrack_args:
            # Diviser les arguments correctement
            import shlex
            cmd.extend(shlex.split(self.args.aircrack_args))
        
        # Vérifier si -w n'est pas déjà spécifié
        if '-w' not in cmd and '--wordlist' not in cmd:
            cmd.append('-w')
            cmd.append('-')  # stdin
        
        print(f"[*] Commande: {' '.join(cmd)}")
        
        try:
            # Démarrer aircrack-ng
            self.aircrack_proc = subprocess.Popen(
                cmd,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                bufsize=1
            )
            
            total = chunk_end - chunk_start
            processed = 0
            
            # Envoyer les combinaisons
            for combo in self.generate_combinations_for_chunk(chunk_start, chunk_end):
                if not self.running:
                    break
                
                self.aircrack_proc.stdin.write(combo + '\n')
                processed += 1
                
                # Envoyer une mise à jour de progression toutes les 1000 combinaisons
                if processed % 1000 == 0:
                    progress = (processed / total) * 100
                    self.send_progress_update(progress)
                    
                    # Vérifier si aircrack a terminé (mot de passe trouvé)
                    if self.check_aircrack_output():
                        return True
            
            # Finaliser
            self.aircrack_proc.stdin.close()
            
            # Attendre la fin
            stdout, stderr = self.aircrack_proc.communicate()
            
            # Vérifier si le mot de passe a été trouvé
            if "KEY FOUND" in stdout or "Mot de passe trouvé" in stdout:
                print("[+] Mot de passe trouvé!")
                # Extraire le mot de passe
                for line in stdout.split('\n'):
                    if "KEY FOUND" in line or "Mot de passe trouvé" in line:
                        # Essayer d'extraire le mot de passe
                        parts = line.split('[')
                        if len(parts) > 1:
                            password = parts[1].split(']')[0]
                            return True, password
                return True, "Password found (check output)"
            
            return False, None
            
        except Exception as e:
            print(f"[-] Erreur aircrack: {e}")
            return False, None
    
    def check_aircrack_output(self):
        """Vérifie si aircrack a trouvé le mot de passe"""
        if not self.aircrack_proc:
            return False
        
        # Lire la sortie non-bloquante
        import select
        ready, _, _ = select.select([self.aircrack_proc.stdout], [], [], 0)
        
        if ready:
            output = self.aircrack_proc.stdout.read(1024)
            if "KEY FOUND" in output:
                return True
        
        return False
    
    def send_progress_update(self, progress: float):
        """Envoie une mise à jour de progression au serveur"""
        request = {
            'action': 'update_progress',
            'progress': progress
        }
        self.send_request(request)
    
    def heartbeat(self):
        """Envoie des battements de cœur au serveur"""
        while self.running:
            time.sleep(30)
            request = {'action': 'heartbeat'}
            if not self.send_request(request):
                print("[-] Perte de connexion au serveur")
                self.running = False
    
    def work_loop(self):
        """Boucle principale de travail"""
        # Démarrer le thread heartbeat
        heartbeat_thread = threading.Thread(target=self.heartbeat)
        heartbeat_thread.daemon = True
        heartbeat_thread.start()
        
        while self.running:
            try:
                # Demander du travail
                request = {'action': 'get_work'}
                if not self.send_request(request):
                    print("[-] Perte de connexion")
                    break
                
                # Recevoir la réponse
                response_data = self.receive_data()
                response = json.loads(response_data)
                
                if response['status'] == 'work':
                    print(f"[+] Travail reçu: chunk {response['chunk_start']}-{response['chunk_end']}")
                    
                    # Exécuter aircrack avec ce chunk
                    found, password = self.run_aircrack(
                        response['chunk_start'],
                        response['chunk_end']
                    )
                    
                    # Signaler la fin du travail
                    request = {
                        'action': 'work_complete',
                        'found': found,
                        'password': password if found else None
                    }
                    self.send_request(request)
                    
                    if found:
                        print(f"[+] Mot de passe trouvé: {password}")
                        self.running = False
                        break
                    
                elif response['status'] == 'no_work':
                    print("[*] Pas de travail disponible. Attente...")
                    time.sleep(10)
                    
                elif response['status'] == 'stop':
                    print(f"[+] Serveur demande l'arrêt. Mot de passe: {response.get('password')}")
                    self.running = False
                    break
                    
            except (json.JSONDecodeError, KeyError) as e:
                print(f"[-] Erreur de communication: {e}")
                time.sleep(5)
            except KeyboardInterrupt:
                print("\n[+] Arrêt demandé par l'utilisateur")
                self.running = False
            except Exception as e:
                print(f"[-] Erreur: {e}")
                time.sleep(5)
    
    def run(self):
        """Exécute le client"""
        if not self.connect_to_server():
            return
        
        print("[+] Client prêt. Début du travail...")
        self.work_loop()
        
        if self.aircrack_proc:
            self.aircrack_proc.terminate()
        
        print("[+] Client arrêté")

def main():
    parser = argparse.ArgumentParser(description='WordCrunch Client - Client pour attaques distribuées')
    
    # Paramètres réseau
    parser.add_argument('--host', required=True,
                       help='Adresse IP du serveur maître')
    parser.add_argument('--port', type=int, default=9999,
                       help='Port du serveur (défaut: 9999)')
    
    # Paramètres aircrack-ng
    parser.add_argument('-a', '--aircrack-args', required=True,
                       help='Arguments pour aircrack-ng (ex: "-e MonWifi capture.cap")')
    
    args = parser.parse_args()
    
    client = WordCrunchClient(args)
    client.run()

if __name__ == '__main__':
    main()
